# Smart Parking Analytics Pipeline

## الخدمات والإصدارات

| الخدمة | الإصدار | المنفذ | الوصف |
|---------|---------|--------|---------|
| **Kafka** | 4.3.2 | 29092 / 9092 | Message broker (KRaft mode) |
| **NiFi** | 2.12.0 | 8443 | Data flow automation & ETL |
| **Spark Master** | 4.2.1 | 8081 / 7077 | Cluster manager |
| **Spark Worker** | 4.2.1 | 8082 | Task executor |
| **MySQL** | 8.0 | 3306 | Relational database |

## المتطلبات المسبقة

تأكد من تثبيت Docker و Docker Compose:

```bash
docker --version
docker compose version
```

إذا لم يكونا مثبتين، حمّل **Docker Desktop** من:  
🔗 https://docs.docker.com/desktop/setup/install/windows-install/

## تشغيل الخدمات

```bash
# تشغيل جميع الخدمات
docker compose up -d

# التحقق من حالة الخدمات
docker compose ps

# لتشغيل خدمة محددة مثل spark
docker compose up -d spark
```

## الوصول للواجهات

| الخدمة | الرابط | بيانات الدخول |
|---------|--------|---------------|
| **NiFi** | https://localhost:8443/nifi | admin / adminadmin1234 |
| **Spark Master** | http://localhost:8081 | — |
| **Spark Worker** | http://localhost:8082 | — |

## إيقاف الخدمات

```bash
docker compose down         
```