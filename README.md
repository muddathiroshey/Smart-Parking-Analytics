# Smart Parking Analytics Pipeline

خط معالجة بيانات لمواقف السيارات (إعادة تشغيل بيانات حقيقية ليوم واحد):

**Producer → Kafka (`parking-raw`) → NiFi → Kafka (`parking-clean`) → Spark → Oracle**

> كل الأوامر مكتوبة لـ **PowerShell على Windows**، وتُنفَّذ من داخل مجلد المشروع. لفتح PowerShell داخل المجلد: افتحه في المستكشف، كليك يمين على مساحة فارغة، ثم **Open in Terminal**.

## الخدمات

| الخدمة | الإصدار | الرابط / المنفذ من جهازك | الوصف |
|---------|---------|--------------------------|---------|
| **Kafka** | 4.3.2 | `localhost:29092` (من جهازك) / `kafka:9092` (من داخل Docker) | Message broker (KRaft) |
| **Kafka UI** | latest | http://localhost:8090 | لمشاهدة المواضيع والرسائل |
| **NiFi** | 2.13.0 | https://localhost:8443/nifi | تنظيف ونقل البيانات |
| **Spark Master** | 4.2.1 | http://localhost:8081 (و `7077`) | مدير العنقود |
| **Spark Worker** | 4.2.1 | http://localhost:8082 | منفّذ المهام |
| **Oracle Database Free** | latest (26ai) | `localhost:1522` | قاعدة البيانات |

## بيانات الدخول (للتطوير المحلي فقط)

| الخدمة | المستخدم | كلمة المرور | ملاحظات |
|---------|----------|-------------|---------|
| **NiFi** | `admin` | `adminadmin1234` | المتصفح سيحذّر من الشهادة: Advanced ثم Proceed to localhost |
| **Oracle (تطبيق)** | `parking` | `Parking_Pass_123` | الاسم الخدمي (Service name): `FREEPDB1` |
| **Oracle (مدير)** | `SYSTEM` | `Oracle_Pass_123` | نفس كلمة SYS و PDBADMIN |

عنوان JDBC من داخل حاويات Docker (مثل Spark):
`jdbc:oracle:thin:@//oracle:1521/FREEPDB1`

عنوان الاتصال من جهازك (مثل SQL Developer): المضيف `localhost`، المنفذ `1522`، Service name `FREEPDB1`.

> منفذ Oracle على جهازك هو **1522** وليس 1521 حتى لا يتعارض مع أي Oracle آخر يعمل عندك. داخل Docker المنفذ يبقى 1521.

## المتطلبات المسبقة

افحص كل بند أولاً. إذا ظهرت النتيجة المطلوبة فتخطَّ التثبيت.

**الموارد:** المشروع ثقيل. يحتاج حوالي **10 جيجابايت ذاكرة** لـ Docker (تقدير تقريبي) ومساحة قرص كبيرة، فصورة Oracle وحدها عدة جيجابايت. أغلق أي حاويات أخرى لا تحتاجها (مثل Oracle قديم) قبل البدء.

### 1. Docker Desktop

```powershell
docker --version
docker compose version
```

- **النتيجة المطلوبة:** يطبع كل أمر رقم إصدار.
- **إذا لم يعمل:** حمّل Docker Desktop من https://docs.docker.com/desktop/setup/install/windows-install/ واترك خيار **Use WSL 2** مفعّلاً، ثم افتحه وانتظر حتى يظهر أن المحرك يعمل (Engine running)، ثم أغلق PowerShell وافتحه من جديد.
- **يجب أن يبقى Docker Desktop مفتوحاً** طوال العمل.

### 2. Python 3

```powershell
python --version
```

- **النتيجة المطلوبة:** `Python 3.x.x`.
- **إذا لم يعمل** أو فتح متجر Microsoft: حمّل Python من https://www.python.org/downloads/ وفعّل **Add python.exe to PATH** أثناء التثبيت، ثم أغلق PowerShell وافتحه من جديد.

### 3. venv

```powershell
python -m venv $env:TEMP\venv-check
if ($LASTEXITCODE -eq 0) { "venv OK" }
Remove-Item -Recurse -Force $env:TEMP\venv-check
```

- **النتيجة المطلوبة:** تظهر العبارة `venv OK`.
- **إذا ظهر خطأ:** أعد تثبيت Python من الرابط السابق (venv يأتي معه) ثم أعد الفحص.

### 4. Git

```powershell
git --version
```

- **إذا لم يعمل:** حمّله من https://git-scm.com/downloads

## تحميل المشروع

```powershell
git clone https://github.com/muddathiroshey/Smart-Parking-Analytics
cd Smart-Parking-Analytics
```

## الخطوة 1: تشغيل الخدمات

```powershell
docker compose up -d
docker compose ps
```

أول تشغيل يحمّل الصور ويأخذ وقتاً، وبعده انتظر:

- **Oracle:** 3 إلى 10 دقائق في أول مرة (ينشئ قاعدة البيانات). تابع بـ `docker compose logs -f oracle` وانتظر حتى تظهر العبارة `DATABASE IS READY TO USE!`، ثم اضغط Ctrl+C للخروج من المتابعة. يجب أن تظهر الحالة `(healthy)` في `docker compose ps`.
- **NiFi:** عدة دقائق. لا تفتح الواجهة قبل أن تنتهي.

للتأكد من أن Oracle والمستخدم `parking` جاهزان:

```powershell
docker exec -it oracle-parking sqlplus parking/Parking_Pass_123@FREEPDB1
```

داخل `SQL>` اكتب `SELECT 'ok' FROM dual;` ثم Enter، فيظهر `ok`. اخرج بـ `EXIT`.

> سكربت إنشاء المستخدم (`oracle/init/01_create_user.sql`) يعمل **مرة واحدة فقط** عند أول تشغيل. إذا ظهر خطأ `invalid username/password`، فالسكربت لم يعمل. راجع قسم "إعادة تعيين Oracle" أدناه.

## الخطوة 2: إنشاء مواضيع Kafka

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic parking-raw --bootstrap-server kafka:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic parking-clean --bootstrap-server kafka:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka:9092
```

إذا ظهرت رسالة أن الموضوع موجود مسبقاً فهذا طبيعي. المواضيع لا تُحفظ في Git، وكل شخص ينشئها على جهازه.

## الخطوة 3: استيراد تدفق NiFi

الملف: `nifi-flow/Nifi.json`

1. افتح https://localhost:8443/nifi وسجّل الدخول.
2. من الشريط العلوي اسحب أيقونة **Process Group** إلى منطقة العمل.
3. في النافذة اضغط أيقونة **الرفع (Browse)** بجانب حقل الاسم، واختر `nifi-flow/Nifi.json`، ثم **Add**.
4. كليك يمين على المجموعة، **Configure**، تبويب **Controller Services**، واضغط **رمز البرق** بجانب كل خدمة ثم **Enable**.
5. أغلق النافذة، ادخل المجموعة بنقرة مزدوجة، اضغط **Ctrl+A**، ثم **Start** في صندوق Operate.

إعدادات الاتصال بـ Kafka من داخل NiFi: العنوان `kafka:9092` (وليس `localhost:29092`)، المدخل `parking-raw`، المخرج `parking-clean`.

## الخطوة 4: تشغيل مصدر البيانات (Producer)

**مرة واحدة فقط:**

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

> إذا ظهر خطأ "running scripts is disabled" نفّذ مرة واحدة: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` ثم أعد المحاولة.

**في كل مرة:**

```powershell
.venv\Scripts\Activate.ps1
python producer.py --file data/melbourne_one_day_2018.csv --speed 300
```

- يجب أن يبدأ سطر PowerShell بـ `(.venv)`.
- يطبع أولاً `loaded 179502 events`، ثم يطبع تقدمه كل 1000 حدث.
- `--speed 300` يعيد يوماً كاملاً خلال حوالي 5 دقائق. الأعلى أسرع، والأقل أبطأ.
- لاختبار بدون Kafka: أضف `--dry-run --speed 1000000`.
- للإيقاف: Ctrl+C. الرسائل المرسلة تبقى في Kafka.
- **أعد التشغيل فقط بعد تصفير المواضيع** (انظر أدناه)، وإلا ستتكرر نفس الأحداث.

للتحقق من الوصول: افتح http://localhost:8090 ثم **Topics**، ثم **parking-raw**، وراقب **Message Count**. المتوقع **179,502** في النهاية، ويظهر `parking-clean` بعدد أكبر قليلاً لأن NiFi يكتب بمعاملات (transactions) تضيف سجلات تحكّم، وليست رسائل مكررة.

## الخطوة 5: Spark والاتصال بـ Oracle

مجلد المهام: `spark/jobs/` (يظهر داخل الحاوية في `/opt/spark-jobs`). صورة Spark تحتوي على Python و Java 21.

**اختبار أن Spark يصل إلى Oracle:**

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy --packages com.oracle.database.jdbc:ojdbc11:23.26.4.0.0 /opt/spark-jobs/test_oracle.py
```

- أول مرة يحمّل مكتبة Oracle JDBC من الإنترنت فيأخذ دقيقة.
- **النتيجة المطلوبة:** جدول فيه كلمة `connected`.

**لمهمة حقيقية** تقرأ من Kafka وتكتب في Oracle، أضف موصّل Kafka إلى `--packages` (مفصولاً بفاصلة بدون مسافات) وغيّر اسم الملف:

```
--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,com.oracle.database.jdbc:ojdbc11:23.26.4.0.0
```

وفي كود المهمة: عنوان Kafka `kafka:9092`، الموضوع `parking-clean`، وعنوان قاعدة البيانات `jdbc:oracle:thin:@//oracle:1521/FREEPDB1` بالمستخدم `parking`.

## تشغيل المشروع كاملاً (للعرض)

1. `docker compose up -d` وانتظر Oracle (healthy) وانتظر NiFi.
2. تأكد من وجود الموضوعين.
3. شغّل تدفق NiFi (Ctrl+A ثم Start).
4. شغّل مهمة Spark.
5. شغّل الـ Producer في آخر خطوة، ليرى الجمهور البيانات تتحرك عبر كل مرحلة.
6. راقب: Kafka UI (عدد رسائل `parking-raw` ثم `parking-clean`)، ثم NiFi، ثم Spark UI، ثم جداول Oracle.

## تنسيق الأحداث

الأحداث في `parking-raw` بصيغة JSON، وبعد NiFi تُضاف إليها `processed_at`:

| الحقل | الوصف |
|--------|---------|
| `event_id` | معرف فريد (UUID) |
| `zone_number` | رقم الشارع (StreetId)، نص |
| `bay_id` | معرف الموقف، نص |
| `event_type` | `entry` أو `exit` |
| `event_time` | وقت الحدث بتوقيت **UTC** (من توقيت Melbourne) |
| `street_name` | اسم الشارع |
| `sign` | لافتة الموقف، قد تكون فارغة |
| `duration_minutes` | مدة الإيقاف بالدقائق، **نص** (قد تحتوي فاصلة مثل `1,440`) |
| `ingest_time` | وقت إرسال الحدث إلى Kafka (UTC) |
| `processed_at` | وقت معالجة NiFi (UTC، بدون ذكر المنطقة الزمنية) |

> **مهم:** توقيت Melbourne هو UTC+10 أو UTC+11 حسب الموسم. حوّل الوقت إلى توقيت Melbourne قبل التجميع بالساعة أو بيوم الأسبوع، وإلا ستنزاح ساعات الذروة. `event_time` هو من أبريل 2018، بينما `ingest_time` هو وقت التشغيل الحالي.

## ملاحظات معروفة (حتى تُصلح في NiFi)

- **كل رسالة في `parking-clean` ملفوفة بمصفوفة** `[{...}]`، بينما `parking-raw` كائن عادي. يجب أن يقرأها Spark كمصفوفة حتى يُعدَّل إعداد **Output Grouping** في JsonRecordSetWriter.
- **الترتيب غير مضمون**: قد تصل الأحداث مختلطة بحدود نحو 36 دقيقة من زمن البيانات. استخدم نوافذ على `event_time` ولا تعتمد على ترتيب الوصول.
- `duration_minutes` نص، و 7 صفوف فيها فاصلة (`1,440`). أزل الفاصلة قبل التحويل إلى رقم.
- **أحداث منتصف الليل**: حوالي 3,600 حدث عند بداية اليوم و 3,300 عند نهايته هي سيارات كانت متوقفة قبل بداية اليوم أو بعد نهايته، وليست وصولات حقيقية. استبعدها أو علّمها قبل حساب ساعات الذروة.
- حوالي 31% من الأحداث ليس لها `sign`.

## إيقاف وتصفير

```powershell
# إيقاف مؤقت مع الاحتفاظ بكل شيء (الأفضل نهاية اليوم)
docker compose stop

# إزالة الحاويات مع الاحتفاظ بالبيانات
docker compose down

# تحذير: يحذف كل البيانات (Kafka و NiFi و Oracle)
docker compose down -v
```

**تصفير مواضيع Kafka قبل إعادة تشغيل الـ Producer:**

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --delete --topic parking-raw --bootstrap-server kafka:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --delete --topic parking-clean --bootstrap-server kafka:9092
```

انتظر 10 ثوانٍ ثم أنشئهما من جديد (الخطوة 2). وصفّر جداول Oracle ومجلد checkpoint الخاص بـ Spark إن وُجد.

**إعادة تعيين Oracle فقط** (مثلاً إذا لم يُنشأ المستخدم، أو بعد تعديل سكربت SQL):

```powershell
docker compose rm -sf oracle
docker volume ls
```

في القائمة ابحث عن اسم ينتهي بـ `_oracle_data` (يبدأ باسم المجلد بأحرف صغيرة، مثل `smart-parking-analytics_oracle_data`) واحذفه، ثم ابدأ Oracle من جديد:

```powershell
docker volume rm smart-parking-analytics_oracle_data
docker compose up -d oracle
```

## مصدر البيانات

بيانات حساسات مواقف السيارات في مدينة Melbourne ليوم 18/04/2018 (ملف `data/melbourne_one_day_2018.csv`). المصدر: **City of Melbourne Open Data**، ترخيص CC BY: https://data.melbourne.vic.gov.au/
