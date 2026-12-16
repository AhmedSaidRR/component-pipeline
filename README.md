# component-pipeline - المرحلة 1 من 8

مشروع تعليمي: pipeline لداتا قطع إلكترونية (part number, manufacturer, category, lifecycle, price).
الهدف النهائي: مصدرين (REST API + scraping) → Kafka → طبقة raw بـ Parquet → تنضيف بـ Pandas و PySpark جوه Airflow → خطوة تصنيف بـ LLM على Bedrock → Postgres (star schema) → واجهة FastAPI.
كل مرحلة عبارة عن class بتورث من `BaseStage`.

**الوضع الحالي: المرحلة 1 بس.** مفيش Kafka ولا Spark ولا Airflow ولا AWS ولا Bedrock لسه. الداتا هنا من API مزيف محلي (200 قطعة وهمية) عشان المشروع يشتغل من غير إنترنت ومن غير مفاتيح.

## المتطلبات

- ويندوز + Python 3.9 أو أحدث (يفضَّل 3.11+). للتأكد: `python --version`
- إنترنت مرة واحدة لتحميل مكتبتين (requests و pytest)

## التشغيل - خطوة بخطوة (PowerShell)

1. افتح فولدر المشروع:

```powershell
cd C:\dev\component-pipeline
```

2. اعمل بيئة افتراضية (venv):

```powershell
python -m venv .venv
```

3. نزّل المكتبات. من غير تفعيل، وده بيتفادى مشكلة سياسة السكربتات في ويندوز:

```powershell
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

4. اعمل ملف الإعدادات:

```powershell
Copy-Item .env.example .env
```

5. **نافذة أولى**: شغّل الـ API المزيف وسيبها مفتوحة:

```powershell
.\.venv\Scripts\python.exe scripts\mock_api.py
```

المفروض يطبع:

```
mock API ready: http://127.0.0.1:8000/components  (200 records)
press Ctrl+C to stop
```

6. **نافذة تانية** في نفس الفولدر: شغّل المرحلة:

```powershell
.\.venv\Scripts\python.exe run_stage1.py
```

المفروض تشوف في الآخر:

```
pipeline: api_source -> jsonl_writer
source  : http://127.0.0.1:8000/components
saved to: C:\dev\component-pipeline\data\raw\components_api_20261217T001530Z.jsonl
```

7. الاختبارات (بتشتغل من غير نت ومن غير الـ API):

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

المفروض: `21 passed`

لو `python` مش موجود في الطرفية، استخدم `py -3` مكانه في كل الأوامر.

## اللي بيحصل جوه

| الملف | دوره |
| --- | --- |
| `src/pipeline/base.py` | `BaseStage` و `BaseSource` و `StageError` - الـ blueprint اللي كل stage بيورث منه |
| `src/pipeline/sources/api_source.py` | المصدر الأول: `requests` + timeout + retry + فلترة الحقول الناقصة |
| `src/pipeline/storage.py` | `JsonlWriter`: يكتب الـ records في ملف JSONL |
| `src/pipeline/config.py` | يقرأ `.env` و `config/pipeline.json` ويبني الـ stages |
| `src/pipeline/runner.py` | يشغّل الـ stages بالترتيب ويطبع النتيجة |
| `config/pipeline.json` | قائمة الـ stages - إضافة stage جديد = تعديل الملف ده، مش الكود |
| `run_stage1.py` | نقطة التشغيل |
| `scripts/mock_api.py` | API مزيف محلي بـ 200 قطعة |
| `tests/` | 21 اختبار أوفلاين |
| `docs/stage1-explained-ar.md` | شرح كل مفهوم بالعربي |

## سؤالين هيجيوا في دماغك

- **ليه 200 record والواحد منهم سعره `null`؟** لأن المصدر بيتأكد إن الحقل موجود مش إن قيمته صح. التنضيف ده شغل المرحلة 2.
- **عايز أشوف الداتا؟**

```powershell
Get-Content .\data\raw\components_api_*.jsonl -TotalCount 3
```

## git - انت اللي تعمله

```powershell
git init
git add .
git commit -m "stage 1: BaseStage blueprint, API source, config-driven pipeline"
git branch -M main
git remote add origin https://github.com/AhmedSaidRR/component-pipeline.git
git push -u origin main
```

ملف `.env` ومخرجات `data/raw` متجاهلين في `.gitignore`، فمش هيترفعوا.

## اللي جاي

المرحلة 2: مصدر تاني (scraping بـ BeautifulSoup) + schema موحّد للمصدرين + تنضيف بـ Pandas وتلات quality checks.
