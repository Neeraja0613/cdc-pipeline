\# Real-Time CDC Pipeline with Debezium, Kafka \& PostgreSQL



\## 📌 Overview

This project implements a \*\*real-time Change Data Capture (CDC) pipeline\*\* using:

\- PostgreSQL (Source Database)

\- Debezium (CDC Connector)

\- Apache Kafka (Event Streaming)

\- Custom Consumer Service

\- PostgreSQL (Target Database)

\- Docker Compose (Orchestration)

The system captures database changes from a source PostgreSQL database and replicates them in real-time to a target database with transformation and idempotent handling.





\## 🏗 Architecture

Source DB  

&nbsp;  ↓ (Logical Replication - WAL)  

Debezium Connector  

&nbsp;  ↓  

Kafka Topic  

&nbsp;  ↓  

Custom Consumer  

&nbsp;  ↓  

Target DB  





\## ⚙️ Technologies Used

\- PostgreSQL 15

\- Debezium PostgreSQL Connector

\- Apache Kafka

\- Kafka Connect

\- Docker \& Docker Compose

\- Custom Consumer (Node.js / Python)





\## 🚀 Features Implemented

\- ✅ Logical replication (`wal\_level=logical`)

\- ✅ Debezium PostgreSQL connector

\- ✅ Real-time event streaming via Kafka

\- ✅ Data transformation (cents → dollars)

\- ✅ Idempotent UPSERT handling

\- ✅ DELETE event handling

\- ✅ Tombstone event handling

\- ✅ Schema evolution support

\- ✅ Fully containerized setup





\## 📂 Project Structure



```



cdc-pipeline/

│

├── docker-compose.yml

├── .env.example

├── connector/

│   └── debezium-pg-connector.json

├── consumer/

│   └── app.py       #(consumer source code)

└── README.md



````





\## 🛠 Setup Instructions



\### 1️⃣ Clone the Repository

```bash

git clone <your-repo-url>

cd cdc-pipeline

````



\### 2️⃣ Create Environment File

Copy example file:

```bash

cp .env.example .env

```

Update values if needed.





\### 3️⃣ Start the System

```bash

docker compose up -d

```

This starts:

\* Zookeeper

\* Kafka

\* Kafka Connect

\* Source PostgreSQL

\* Target PostgreSQL

\* Consumer Service





\### 4️⃣ Register Debezium Connector

```bash

curl -X POST -H "Content-Type: application/json" \\

--data @connector/debezium-pg-connector.json \\

http://localhost:8083/connectors

```



Check status:

```bash

curl http://localhost:8083/connectors/postgres-connector/status

```

Expected: `RUNNING`





\## 🧪 Verification Steps



\### INSERT Test

```sql

INSERT INTO products (id, name, price\_cents)

VALUES (1001, 'Test Product', 12345);

```



Check target DB:

```sql

SELECT \* FROM products\_replicated WHERE id=1001;

```

Expected:

\* price\_dollars = 123.45



\### UPDATE Test

```sql

UPDATE products

SET price\_cents = 54321

WHERE id = 1001;

```

Target should reflect updated value (543.21).



\### DELETE Test

```sql

DELETE FROM products WHERE id=1001;

```

Record should be removed from target DB.



\### Schema Evolution Test

```sql

ALTER TABLE products ADD COLUMN description VARCHAR(255);

```

System should continue running without crashing.



\## 🔁 Data Transformation

The consumer performs:

\* `price\_cents` → `price\_dollars`

\* Idempotent UPSERT

\* Delete handling

\* Tombstone event skipping



\## 📊 Why This Matters

This architecture is commonly used in:

\* Real-time analytics systems

\* Microservices data sync

\* Data warehousing pipelines

\* Financial transaction processing

\* E-commerce inventory systems



\## 🧹 Cleanup

Stop containers:

```bash

docker compose down

```



Remove volumes (optional):

```bash

docker compose down -v

```



\## 🎯 Conclusion

This project demonstrates a production-style CDC pipeline with:

\* Event-driven architecture

\* Real-time streaming

\* Fault tolerance

\* Data transformation

\* Idempotent processing

\* Full Docker orchestration





\### Author

Neeraja



