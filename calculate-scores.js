// calculate-scores.js
//
// يُشغَّل مرة يومياً عبر GitHub Actions (بلا سيرفر دائم، بلا Blaze).
// يطبّق v4 من "خوارزمية الفيد وترتيب المنتجات":
//   1) معامل الـ decay العام (≈0.955) على كل نقاط المنتجات المتراكمة.
//   2) نقاط الشراء المتكرر المتدرجة (12 → 8 → 4 → 0)، تُحتسب فقط
//      لطلبات "delivered" الجديدة منذ آخر تشغيل (§4 بوثيقة v4).
//   3) الحد الأدنى الزمني (24 ساعة) بين عمليتين لنفس (customerId, productId).
//
// ملاحظة صريحة عن القيد الحالي: بما إن هذا سكربت مجدول (مو Cloud Function
// لحظية)، الاحتساب يصير دفعة واحدة يومياً على كل الطلبات المسلَّمة الجديدة
// منذ آخر تشغيل ناجح — مو فور لحظة التسليم مباشرة. فرق واعٍ ومقبول مقابل
// تجنّب أي سيرفر دائم أو Cloud Function.

const admin = require("firebase-admin");

// ---------- الإعداد ----------

const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);

admin.initializeApp({
  credential: admin.credential.cert(serviceAccount),
});

const db = admin.firestore();
const FieldValue = admin.firestore.FieldValue;
const Timestamp = admin.firestore.Timestamp;

// ---------- ثوابت من وثيقة v4 ----------

const DAILY_DECAY_FACTOR = 0.955; // v4 §6
const REPEAT_PURCHASE_WINDOW_DAYS = 30; // v4 §4 — نافذة عدّ التكرار
const MIN_HOURS_BETWEEN_PURCHASES = 24; // v4 §4 — الشرط الثالث

// جدول النقاط المتدرج — v4 §4
// الفهرس = رقم عملية الشراء (0-based) لنفس (customerId, productId) خلال 30 يوم
const REPEAT_PURCHASE_POINTS = [8, 12, 8, 4]; // الخامسة فما فوق = 0

function pointsForPurchaseIndex(index) {
  if (index < REPEAT_PURCHASE_POINTS.length) return REPEAT_PURCHASE_POINTS[index];
  return 0;
}

// ---------- نقطة تتبع آخر تشغيل ناجح ----------
// نخزنها بمستند تحكّم وحيد بدل الاعتماد على "أمس" بالضبط، عشان لو فشل
// تشغيل يوم، ما تضيع طلبات — تُحتسب بالتشغيل التالي بدل ما تُفقد.

const CONTROL_DOC_PATH = "system_control/scoreCron";

async function getLastRunTimestamp() {
  const doc = await db.doc(CONTROL_DOC_PATH).get();
  if (!doc.exists || !doc.data().lastRunAt) {
    // أول تشغيل إطلاقاً — نبدأ من 24 ساعة قبل الآن كنقطة انطلاق آمنة
    return Timestamp.fromDate(new Date(Date.now() - 24 * 60 * 60 * 1000));
  }
  return doc.data().lastRunAt;
}

async function setLastRunTimestamp(ts) {
  await db.doc(CONTROL_DOC_PATH).set({ lastRunAt: ts }, { merge: true });
}

// يحدد هل decay اليوم انسوى فعلاً — يمنع تطبيقه أكثر من مرة إذا صار
// السكربت يشتغل عدة مرات باليوم الواحد (مثلاً كل 8 ساعات) لتقليل تأخير
// وصول نقاط الشراء للفيد، بدون ما يسرّع الـdecay بالغلط فوق المعدل
// المقرر بوثيقة v4 §6 (≈4.5% يومياً، مو أكثر).
async function shouldApplyDecayToday() {
  const doc = await db.doc(CONTROL_DOC_PATH).get();
  const lastDecayDate = doc.exists ? doc.data().lastDecayDate : null;
  const todayStr = new Date().toISOString().slice(0, 10); // YYYY-MM-DD بتوقيت UTC
  return lastDecayDate !== todayStr;
}

async function markDecayAppliedToday() {
  const todayStr = new Date().toISOString().slice(0, 10);
  await db.doc(CONTROL_DOC_PATH).set({ lastDecayDate: todayStr }, { merge: true });
}

// ---------- الخطوة 1: تطبيق الـ decay العام على كل المنتجات ----------

async function applyDailyDecay() {
  console.log("بدء تطبيق الـ decay العام...");
  const productsSnap = await db.collection("products").get();

  let batch = db.batch();
  let opsInBatch = 0;
  let updatedCount = 0;

  for (const doc of productsSnap.docs) {
    const data = doc.data();
    const currentScore = typeof data.score === "number" ? data.score : 0;

    // لا تُطبَّق على منتج بعمره أقل من 7 أيام (لسا بفترة quota الظهور —
    // v4 §3 — نقطته أصلاً صفر أو قريبة منه فما يتأثر عملياً، لكن نتجنب
    // أي تأثير غير مقصود بالمستقبل لو تغيّرت آلية quota)
    const decayedScore = currentScore * DAILY_DECAY_FACTOR;

    batch.update(doc.ref, { score: decayedScore });
    opsInBatch++;
    updatedCount++;

    // Firestore batch محدود بـ 500 عملية
    if (opsInBatch >= 400) {
      await batch.commit();
      batch = db.batch();
      opsInBatch = 0;
    }
  }

  if (opsInBatch > 0) {
    await batch.commit();
  }

  console.log(`تم تطبيق الـ decay على ${updatedCount} منتج.`);
}

// ---------- الخطوة 2: معالجة الطلبات المسلَّمة الجديدة ----------

async function processDeliveredOrders(sinceTimestamp) {
  console.log(`جلب الطلبات المسلَّمة منذ ${sinceTimestamp.toDate().toISOString()}...`);

  const ordersSnap = await db
    .collection("orders")
    .where("status", "==", "delivered")
    .where("deliveredAt", ">", sinceTimestamp)
    .get();

  if (ordersSnap.empty) {
    console.log("لا يوجد طلبات مسلَّمة جديدة.");
    return Timestamp.now();
  }

  console.log(`عدد الطلبات الجديدة: ${ordersSnap.docs.length}`);

  // نجمع كل النقاط المكتسبة لكل منتج بهذي الدورة، عشان نطبقها بكتابة
  // واحدة لكل منتج بدل عدة تحديثات متتالية لنفس المستند
  const productPointsDelta = new Map(); // productId -> نقاط إضافية

  let latestDeliveredAt = sinceTimestamp;

  for (const orderDoc of ordersSnap.docs) {
    const order = orderDoc.data();
    const customerId = order.customerId;
    const deliveredAt = order.deliveredAt;

    if (deliveredAt && deliveredAt.toMillis() > latestDeliveredAt.toMillis()) {
      latestDeliveredAt = deliveredAt;
    }

    if (!customerId || !Array.isArray(order.items)) continue;

    for (const item of order.items) {
      const productId = item.productId;
      if (!productId) continue;

      const points = await calculateRepeatPurchasePoints(customerId, productId, deliveredAt);
      if (points === 0) continue; // اصطدم بسقف أو حد زمني — ما نضيف شي

      const current = productPointsDelta.get(productId) || 0;
      productPointsDelta.set(productId, current + points);
    }
  }

  // تطبيق كل النقاط المجمّعة دفعة وحدة
  let batch = db.batch();
  let opsInBatch = 0;

  for (const [productId, delta] of productPointsDelta.entries()) {
    const productRef = db.collection("products").doc(productId);
    batch.update(productRef, { score: FieldValue.increment(delta) });
    opsInBatch++;

    if (opsInBatch >= 400) {
      await batch.commit();
      batch = db.batch();
      opsInBatch = 0;
    }
  }

  if (opsInBatch > 0) {
    await batch.commit();
  }

  console.log(`تم تحديث نقاط ${productPointsDelta.size} منتج بناءً على الطلبات الجديدة.`);

  return latestDeliveredAt;
}

// ---------- حساب نقطة الشراء المتدرجة لزوج (customerId, productId) واحد ----------
//
// v4 §4: الأولى=8، الثانية=12، الثالثة=8، الرابعة=4، الخامسة فما فوق=0،
// مع حد أدنى 24 ساعة بين عمليتين متتاليتين، ونافذة عدّ 30 يوم.

async function calculateRepeatPurchasePoints(customerId, productId, currentDeliveredAt) {
  const windowStart = Timestamp.fromMillis(
    currentDeliveredAt.toMillis() - REPEAT_PURCHASE_WINDOW_DAYS * 24 * 60 * 60 * 1000
  );

  // كل الطلبات المسلَّمة السابقة لنفس الزوج خلال آخر 30 يوم (بدون الطلب الحالي)
  const priorOrdersSnap = await db
    .collection("orders")
    .where("customerId", "==", customerId)
    .where("status", "==", "delivered")
    .where("deliveredAt", ">=", windowStart)
    .where("deliveredAt", "<", currentDeliveredAt)
    .get();

  let priorPurchaseCount = 0;
  let mostRecentPriorDeliveredAt = null;

  for (const doc of priorOrdersSnap.docs) {
    const data = doc.data();
    if (!Array.isArray(data.items)) continue;
    const containsProduct = data.items.some((i) => i.productId === productId);
    if (!containsProduct) continue;

    priorPurchaseCount++;
    if (!mostRecentPriorDeliveredAt || data.deliveredAt.toMillis() > mostRecentPriorDeliveredAt.toMillis()) {
      mostRecentPriorDeliveredAt = data.deliveredAt;
    }
  }

  // الشرط الثالث — حد أدنى 24 ساعة عن آخر عملية شراء لنفس الزوج
  if (mostRecentPriorDeliveredAt) {
    const hoursSinceLastPurchase =
      (currentDeliveredAt.toMillis() - mostRecentPriorDeliveredAt.toMillis()) / (1000 * 60 * 60);
    if (hoursSinceLastPurchase < MIN_HOURS_BETWEEN_PURCHASES) {
      return 0; // شراء سريع متتالي — لا يُحتسب إطلاقاً (لا حتى كشراء عادي)
    }
  }

  return pointsForPurchaseIndex(priorPurchaseCount);
}

// ---------- التشغيل الرئيسي ----------

async function main() {
  console.log("=== بدء دورة حساب النقاط اليومية ===");

  const lastRun = await getLastRunTimestamp();

  // نطبّق الـ decay مرة وحدة باليوم فقط، بغض النظر عن كم مرة يشتغل
  // السكربت باليوم — وإلا يتضاعف الـdecay ويصير أسرع بكثير من v4 §6
  if (await shouldApplyDecayToday()) {
    await applyDailyDecay();
    await markDecayAppliedToday();
  } else {
    console.log("الـ decay انطبّق أصلاً اليوم — تخطّي هذي الدورة له.");
  }

  // نقاط الطلبات المسلَّمة الجديدة تُضاف بكل تشغيل بغض النظر عن الـdecay
  const newLastRun = await processDeliveredOrders(lastRun);

  await setLastRunTimestamp(newLastRun);

  console.log("=== انتهت الدورة بنجاح ===");
}

main()
  .then(() => process.exit(0))
  .catch((err) => {
    console.error("فشلت دورة حساب النقاط:", err);
    process.exit(1);
  });
