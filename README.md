# Smart Parking Analytics Pipeline

خط معالجة بيانات لحظي لمواقف السيارات: **Producer → Kafka → NiFi → Kafka → Spark → MySQL**

> كل الأوامر في هذا الملف مكتوبة لـ **PowerShell على Windows**. لفتحه داخل مجلد المشروع: افتح المجلد في المستكشف ثم كليك يمين على مساحة فارغة واختر **Open in Terminal**.

## الخدمات والإصدارات

| الخدمة | الإصدار | المنفذ | الوصف |
|---------|---------|--------|---------|
| **Kafka** | 4.3.2 | 29092 (من جهازك) / 9092 (داخل Docker) | Message broker (KRaft mode) |
| **NiFi** | 2.13.0 | 8443 | Data flow automation & ETL |
| **Spark Master** | 4.2.1 | 8081 / 7077 | Cluster manager |
| **Spark Worker** | 4.2.1 | 8082 | Task executor |
| **MySQL** | 8.0 | 3306 | Relational database |

## المتطلبات المسبقة

افحص كل بند أولاً. إذا ظهرت النتيجة المطلوبة فتخطَّ التثبيت، وإذا لم تظهر ثبّته بالطريقة الموضحة.

### 1. Docker Desktop

```powershell
docker --version
docker compose version
```

- **النتيجة المطلوبة:** يطبع كل أمر رقم إصدار.
- **إذا لم يعمل:** حمّل Docker Desktop من https://docs.docker.com/desktop/setup/install/windows-install/ واترك خيار **Use WSL 2** مفعّلاً أثناء التثبيت.
- بعد التثبيت افتح Docker Desktop وانتظر حتى يظهر أن المحرك يعمل (Engine running)، ثم أغلق PowerShell وافتحه من جديد وأعد الفحص.
- **يجب أن يبقى Docker Desktop مفتوحاً** طوال العمل على المشروع.
- المشروع يحتاج حوالي 8 جيجابايت من الذاكرة لـ Docker. إذا كان جهازك ضعيفاً شغّل الخدمات واحدة واحدة (انظر "تشغيل الخدمات").

### 2. Python 3

```powershell
python --version
```

- **النتيجة المطلوبة:** `Python 3.x.x`.
- **إذا لم يعمل** أو فتح الأمر متجر Microsoft: حمّل Python من https://www.python.org/downloads/ وفعّل خيار **Add python.exe to PATH** أثناء التثبيت، ثم أغلق PowerShell وافتحه من جديد وأعد الفحص.

### 3. venv

```powershell
python -m venv $env:TEMP\venv-check
if ($LASTEXITCODE -eq 0) { "venv OK" }
Remove-Item -Recurse -Force $env:TEMP\venv-check
```

- **النتيجة المطلوبة:** تظهر العبارة `venv OK`.
- **إذا ظهر خطأ:** أعد تثبيت Python من الرابط السابق (venv يأتي معه على Windows) ثم أعد الفحص.

### 4. مكتبة kafka-python

تُثبَّت داخل بيئة المشروع الافتراضية (`.venv`) وليس على النظام كله. الخطوات في قسم "تشغيل مصدر البيانات" أدناه، ومنها الفحص:

```powershell
python -c "import kafka; print(kafka.__version__)"
```

- **النتيجة المطلوبة:** يظهر رقم إصدار.
- **إذا ظهر `ModuleNotFoundError`:** إما أن البيئة الافتراضية غير مفعّلة (يجب أن يبدأ سطر PowerShell بـ `(.venv)`)، أو أن المكتبة لم تُثبَّت. فعّل البيئة ثم نفّذ `pip install kafka-python`.

## تشغيل الخدمات

تأكد أن Docker Desktop يعمل، ثم من مجلد المشروع:

```powershell
# تشغيل جميع الخدمات
docker compose up -d

# التحقق من حالة الخدمات (يجب أن تظهر Up)
docker compose ps
```

لتشغيل أو إيقاف خدمة واحدة فقط، مثال مع NiFi:

```powershell
# تشغيل NiFi (يشغّل معه kafka و mysql لأنه يعتمد عليهما)
docker compose up -d nifi

# إيقاف NiFi فقط
docker compose stop nifi
```

> NiFi بطيء في أول تشغيل، انتظر بضع دقائق قبل فتح الواجهة. يمكنك متابعته بـ `docker compose logs -f nifi` (اضغط Ctrl+C للخروج من المتابعة).

## إعداد مواضيع Kafka

المواضيع لا تُحفظ في Git، وكل شخص ينشئها على جهازه بعد تشغيل الخدمات:

```powershell
# إنشاء parking-raw (البيانات الخام)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic parking-raw --bootstrap-server kafka:9092

# إنشاء parking-clean (البيانات بعد التنظيف في NiFi)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic parking-clean --bootstrap-server kafka:9092

# التحقق من إنشاء المواضيع
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka:9092
```

إذا ظهرت رسالة أن الموضوع موجود مسبقاً فهذا طبيعي. (المسار `/opt/kafka/bin/...` داخل الحاوية، لذلك هو نفسه على Windows.)

## تشغيل مصدر البيانات (Producer)

يجب أن يكون Kafka شغّالاً والمواضيع قد أُنشئت.

**مرة واحدة فقط (إنشاء البيئة وتثبيت المكتبة):**

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python -c "import kafka; print(kafka.__version__)"
```

> إذا ظهر خطأ "running scripts is disabled on this system" عند التفعيل، نفّذ هذا الأمر مرة واحدة ثم أعد المحاولة:
> `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`

**في كل مرة تريد تشغيل المصدر:**

```powershell
.venv\Scripts\Activate.ps1
python producer.py
```

- اختبار بدون Kafka: أضف `--dry-run --max-polls 3 --interval 20` لتطبع الأحداث ولا ترسلها.
- يستعلم السكريبت من حساسات مدينة Melbourne كل 60 ثانية ويرسل حدثاً عند تغيّر حالة أي موقف.
- **الاستعلام الأول يسجّل الحالة فقط ولا يرسل شيئاً.** تظهر الأحداث بعد الاستعلام الثاني أو الثالث. لإرسال المواقف المشغولة حالياً من البداية أضف `--send-initial`.
- لإيقاف السكريبت اضغط Ctrl+C. الرسائل تبقى محفوظة في Kafka.

**للتحقق من وصول الأحداث** (في نافذة PowerShell ثانية، وهذه لا تحتاج تفعيل `.venv`):

```powershell
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --topic parking-raw --bootstrap-server kafka:9092 --from-beginning --max-messages 5
```

## تنسيق الأحداث (Event Format)

الأحداث في مواضيع Kafka بصيغة JSON بالحقول التالية:

| الحقل | النوع | الوصف |
|--------|-------|---------|
| `event_id` | UUID | معرف فريد للحدث |
| `zone_number` | number | رقم المنطقة |
| `bay_id` | text | معرف موقف السيارة (kerbside id) |
| `event_type` | text | `entry` (دخول) أو `exit` (خروج) |
| `event_time` | ISO 8601 UTC | وقت تغيّر حالة الحساس |
| `ingest_time` | ISO 8601 UTC | وقت التقاط السكريبت للحدث |
| `lat` | number / null | خط العرض (قد يكون null) |
| `lon` | number / null | خط الطول (قد يكون null) |

**مثال لحدث حقيقي:**

```json
{
  "event_id": "42255aaa-891d-42a4-b2b2-c8fc9b0d311f",
  "zone_number": 7156,
  "bay_id": "23948",
  "event_type": "entry",
  "event_time": "2026-11-29T07:14:38+00:00",
  "ingest_time": "2026-11-29T07:19:16+00:00",
  "lat": -37.814076722039104,
  "lon": 144.94258042924025
}
```

> **ملاحظة مهمة:** كل من `event_time` و `ingest_time` بتوقيت **UTC**. توقيت Melbourne هو UTC+11 (حالياً)، لذا حوّل الوقت إلى توقيت Melbourne قبل التجميع بالساعة أو بيوم الأسبوع، وإلا ستنزاح ساعات الذروة 11 ساعة.

> السجلات التي لا تحتوي `kerbsideid` تُتجاهل في الـ Producer لأنه لا يمكن تتبّع تغيّر حالتها، فلن تصل إلى Kafka أصلاً. بقية التنظيف (النوع، الوقت، القيم الناقصة) مسؤولية NiFi.

## إعدادات اتصال NiFi بـ Kafka

من داخل حاوية NiFi استخدم:

- **Bootstrap Server:** `kafka:9092` (وليس `localhost:29092`، لأن `localhost` داخل الحاوية يعني حاوية NiFi نفسها)
- **Input Topic:** `parking-raw`
- **Output Topic:** `parking-clean`

في معالجات Kafka الخاصة بـ NiFi (ابحث عن "Kafka" في قائمة المعالجات، فقد تختلف الأسماء قليلاً بين الإصدارات):

```properties
Bootstrap Servers: kafka:9092
Topic Name(s): parking-raw   (للاستهلاك)
Topic Name(s): parking-clean (للنشر)
```

## الوصول للواجهات

| الخدمة | الرابط / العنوان | بيانات الدخول |
|---------|--------|---------------|
| **Kafka UI** | http://localhost:8090 | — |
| **NiFi** | https://localhost:8443/nifi | admin / adminadmin1234 |
| **Spark Master** | http://localhost:8081 | — |
| **Spark Worker** | http://localhost:8082 | — |
| **MySQL** | localhost:3306 | appuser / apppass (قاعدة البيانات `pipeline_db`) |

> المتصفح سيحذّر من شهادة NiFi غير الموثوقة (self-signed): اضغط Advanced ثم Proceed to localhost. بيانات الدخول هذه للتطوير المحلي فقط.

## إيقاف الخدمات

```powershell
# إيقاف مؤقت مع الاحتفاظ بكل شيء (الأفضل نهاية اليوم)
docker compose stop

# إزالة الحاويات مع الاحتفاظ بالبيانات (المواضيع، تدفقات NiFi، جداول MySQL)
docker compose down

# تحذير: يحذف البيانات أيضاً (المواضيع وتدفقات NiFi وجداول MySQL)
docker compose down -v
```

## مصدر البيانات

بيانات حساسات المواقف من **City of Melbourne Open Data** (ترخيص CC BY):
https://data.melbourne.vic.gov.au/explore/dataset/on-street-parking-bay-sensors/

قد تتأخر البيانات أو تتوقف أحياناً بسبب أعطال شبكة الحساسات.