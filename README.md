# MySQL to Oracle Migration

Python 기반의 **MySQL → Oracle 데이터베이스 이관 프로젝트**입니다.

초기에는 MySQL 데이터를 Oracle로 이관하는 기능을 단일 스크립트에서 검증하는 방식으로 시작했으며,
이후 DDL 변환과 데이터 적재를 분리하여 각 단계의 책임을 명확히 하는 구조로 개선했습니다.

---

## 1. Project Goal

MySQL과 Oracle은 데이터 타입, DEFAULT 표현식, 식별자 규칙,
제약조건 및 DDL 문법 등에 차이가 있습니다.

본 프로젝트는 이러한 이기종 DBMS 간 차이를 Python으로 처리하여 다음 작업을 자동화하는 것을 목표로 합니다.

- MySQL DDL 추출
- MySQL DDL Parsing
- MySQL → Oracle 데이터 타입 변환
- DEFAULT 표현식 변환
- PK / UK / Index 변환
- Table / Column Comment 변환
- Oracle용 DDL 파일 생성
- MySQL 데이터 Batch 조회
- Oracle Batch Insert
- NOT NULL / LOB 컬럼 고려
- 이관 단계 분리 및 구조 개선

---

## 2. Project Evolution

### 01. Prototype

초기 기능 검증 단계입니다.

```text
MySQL
  ↓
Python
  ↓
Oracle
```

주요 목적은 다음과 같습니다.

- MySQL / Oracle DB 연결 검증
- MySQL 데이터 조회
- Oracle 데이터 적재
- 기본적인 데이터 이관 로직 검증

현재 코드:

```text
01_prototype/
└── prototype_migration.py
│   oracle_ddl_extractor.py
```

---

### 02. Separated Pipeline

초기 통합형 구조에서 **DDL 처리와 Data Loading을 별도 단계로 분리**했습니다.

```text
                MySQL
                  │
          ┌───────┴────────┐
          │                │
          ▼                ▼
     DDL Processing     Data Loading
          │                │
          ▼                ▼
   Oracle DDL 생성      Oracle Data 적재
```

현재 코드:

```text
01_prototype/
└── prototype_migration.py
└── oracle_ddl_extractor.py
```

---

## 3. DDL Conversion Pipeline

`mysql_to_oracle_ddl.py`

MySQL의 `SHOW CREATE TABLE` 결과를 분석하여 Oracle에서 실행 가능한 DDL 파일을 생성합니다.

```text
MySQL
  ↓
SHOW CREATE TABLE
  ↓
DDL Parsing
  ↓
MySQL → Oracle Type Mapping
  ↓
DEFAULT / Constraint / Comment 변환
  ↓
Oracle DDL 생성
  ↓
SQL Files
```

### 주요 기능

- MySQL Base Table 목록 조회
- `SHOW CREATE TABLE` 기반 DDL 추출
- Column / PK / UK / Index Parsing
- Oracle 식별자 규칙 대응
- MySQL → Oracle 데이터 타입 매핑
- DEFAULT 함수 변환
- Table / Column Comment 변환
- PK / UK / Index DDL 분리 생성

### 생성 파일

```text
01_tables.sql
02_pk.sql
03_uk.sql
05_indexes.sql
```

---

## 4. Data Loading Pipeline

`mysql_to_oracle_data_loader.py`

Target Object 생성 후 MySQL 데이터를 Oracle에 Batch 방식으로 적재합니다.

```text
MySQL
  ↓
Batch Fetch
  ↓
Column Mapping
  ↓
Data Validation
  ↓
Batch Insert
  ↓
Oracle
```

### 주요 기능

- MySQL `fetchmany()` 기반 Batch 조회
- Oracle `executemany()` 기반 Batch Insert
- Batch 단위 Commit
- Source / Target Column Mapping
- Target Metadata 조회
- NOT NULL 컬럼 검증
- LOB 컬럼 후순위 배치
- Oracle의 Empty String → NULL 특성 보정
- Table 단위 오류 처리 및 Rollback

---

## 5. Representative Type Mapping

| MySQL | Oracle |
|---|---|
| `VARCHAR(n)` | `VARCHAR2(n)` |
| `CHAR(n)` | `CHAR(n)` |
| `TINYINT(1)` | `NUMBER(1)` |
| `SMALLINT` | `NUMBER(5)` |
| `INT` | `NUMBER(10)` |
| `BIGINT` | `NUMBER(19)` |
| `DECIMAL(p,s)` | `NUMBER(p,s)` |
| `FLOAT` | `BINARY_FLOAT` |
| `DOUBLE` | `BINARY_DOUBLE` |
| `DATE` | `DATE` |
| `DATETIME` | `TIMESTAMP(6)` |
| `TIMESTAMP` | `TIMESTAMP(6)` |
| `TEXT` 계열 | `CLOB` |
| `BLOB` 계열 | `BLOB` |
| `BINARY / VARBINARY` | `RAW / BLOB` |
| `JSON` | `CLOB` |

### DEFAULT 변환 예

```text
NOW()              → SYSTIMESTAMP
CURRENT_TIMESTAMP  → SYSTIMESTAMP
CURDATE()          → TRUNC(SYSDATE)
SYSDATE()          → SYSDATE
UUID()             → RAWTOHEX(SYS_GUID())
```

---

## 6. Repository Structure

```text
migration/
│
├── 01_prototype/
│   └── prototype_migration.py
│   └── oracle_ddl_extractor.py
│
├── 02_separated_pipeline/
│   ├── mysql_to_oracle_ddl.py
│   └── mysql_to_oracle_data_loader.py
│
├── .env.example
├── .gitignore
└── README.md
```

---

## 7. Environment Variables

DB 접속정보는 소스코드에 직접 저장하지 않고 `.env` 파일을 통해 관리합니다.

예시:

```env
# MySQL
MYSQL_HOST=your_mysql_host
MYSQL_PORT=3306
MYSQL_USER=your_mysql_user
MYSQL_PASSWORD=your_mysql_password
MYSQL_DATABASE=your_mysql_database

# Oracle
ORACLE_HOST=your_oracle_host
ORACLE_PORT=1521
ORACLE_USER=your_oracle_user
ORACLE_PASSWORD=your_oracle_password
ORACLE_SID=your_oracle_sid
ORACLE_CLIENT_DIR=your_oracle_client_directory
```

실제 접속정보가 포함된 `.env` 파일은 `.gitignore`를 통해 Git Repository에서 제외합니다.

---

## 8. Tech Stack

- Python
- MySQL
- Oracle Database
- `mysql-connector-python`
- `python-oracledb`
- `python-dotenv`

---

## 9. Design Improvement

초기에는 데이터 이관 기능을 중심으로 하나의 프로그램에서 처리했지만,
기능이 확장되면서 DDL 처리와 데이터 적재의 책임을 분리했습니다.

```text
Prototype
   ↓
Integrated Migration Logic
   ↓
DDL / Data Loading Separation
   ↓
Separated Migration Pipeline
```

이 구조를 통해 다음과 같은 개선 효과를 얻었습니다.

- DDL 생성과 Data Loading의 실행 시점 분리
- 각 단계별 오류 확인 용이
- 재실행 범위 축소
- 기능별 유지보수성 향상
- 이후 검증 / 로깅 / 오케스트레이션 기능 확장 기반 마련

---

## 10. Next Step

현재 파이프라인을 기반으로 다음 기능을 확장 목표로 하고 있습니다.

- 설정값 공통화
- DB Connection 공통 모듈화
- Retry / Logging
- Target Object 준비 자동화
- Source / Target 정합성 검증
- Hash Mismatch 진단
- Main Pipeline Orchestration
- Docker Compose 기반 실행환경
- Airflow 기반 Workflow 확장

---

## 11. Security

본 저장소에는 실제 DB 비밀번호, 내부 IP, 실제 운영 계정 등의 민감정보를 포함하지 않습니다.

실제 실행에 필요한 접속정보는 로컬 `.env` 파일에서 관리하며,
Git에는 `.env.example`만 포함합니다.
