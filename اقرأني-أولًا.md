# محلل صفحات فيسبوك حسب السنة — النسخة المصلحة

هذه الحزمة هي الأداة التي استخرجنا بها التعليقات، مع إصلاحاتنا المحلية.

## المحتوى
- `facebook-page-analyzer/`: أداة التحليل (الوضع المجهول فقط: `login=False` ودون كوكيز).
- `facebook-gql-scraper-test/facebook_gql_scraper/`: مكتبة XD-MHLOO/facebook-gql-scraper إصدار 0.14.0 مع إصلاحاتنا.
- `facebook-gql-scraper-test/collect_yemaware.py`: جامع المنشورات الذي تعتمد عليه الأداة.
- `facebook-gql-scraper-test/NOTES-AR.md`: شرح الإصلاحات بالتفصيل.
- `requirements.txt`: المكتبات المطلوبة.

## الإصلاحات
1. إصلاح خطأ استيراد `CaptchaSolvingFailedError` في 0.14.0.
2. مهلات HTTP للجلب والإرسال حتى لا تعلّق الطلبات.
3. مهلة اكتشاف doc_id الكلية ومسار سريع، وقفل اكتشاف عام.
4. جمع شهري متوازٍ، حفظ تدريجي قابل للاستئناف، ترتيب أشخاص، تقارير عربية وCSV.

## التشغيل
```sh
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
./facebook-page-analyzer/analyze --page YemAware --year 2020 --workers 8
```
يلزم Python 3.10 أو أحدث.

## تفاصيل التشغيل
الدليل الكامل في [RUNNING-AR.md](RUNNING-AR.md): التثبيت خطوة بخطوة،
كل الخيارات (`--page` و`--year` و`--workers` و`--sleep` و`--out`
و`--no-replies`)، الاستئناف بعد التوقف بإعادة الأمر نفسه، شرح ملفات
المخرجات (`report-ar.md` و`people.csv` و`posts.csv` و`summary.json`)،
ونصائح التعامل مع تقييد المعدل.

## حدود مثبتة
- التعليقات والردود بالأسماء متاحة في الوضع المجهول.
- أسماء المتفاعلين يرفضها فيسبوك مجهولًا (`LoginRequiredError`)، كما اختبرنا على أول منشور 2021 في 29 ديسمبر 2026.
- أسماء المشاركين غير معروضة من فيسبوك.
- لا توجد في الحزمة أي كوكيز أو كلمات سر أو بيانات جلسة أو مخرجات جمع.
