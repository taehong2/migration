import mysql.connector 
import oracledb
import re
import sys
import hashlib
import os

oracledb.defaults.fetch_lobs = True

from dataclasses import dataclass, field
from typing import List, Optional, Dict, Tuple

try:
    def split_top_level(def_block: str) -> list[str]:
        items, buf = [], []
        depth = 0
        quote = None
        esc = False

        for ch in def_block:
            if quote:
                buf.append(ch)
                if esc:
                    esc = False
                elif ch == '\\':
                    esc = True
                elif ch == quote:
                    quote = None
                continue

            if ch in ("'", '"', '`'):
                quote = ch
                buf.append(ch)
                continue

            if ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1

            if ch == ',' and depth == 0:
                item = ''.join(buf).strip()
                if item:
                    items.append(item)
                buf = []
            else:
                buf.append(ch)

        last = ''.join(buf).strip()
        if last:
            items.append(last)
        return items
    
    def _squeeze_spaces(s: str) -> str:
        return re.sub(r"\s+", " ", s).strip()
        
    def parse_default(rest: str):
        m = re.search(r"\bdefault\s+((?:'[^']*'|\"[^\"]*\"|[^\s,]+))", rest, re.IGNORECASE)
        if not m:
            return None, None, rest

        raw = m.group(1).strip()
        clean = raw.strip().lower()
        
        if clean.startswith("(") and clean.endswith(")"):
            clean = clean[1:-1].strip()

        rest_wo = (rest[:m.start()] + rest[m.end():]).strip()
        rest_wo = _squeeze_spaces(rest_wo)

        return raw, clean, rest_wo
    
    def map_default_to_oracle(default_raw: str, default_clean: str, oracle_type: str, allow_type_override: bool = False):
        warn = None
        default_sql = ""
        
        if default_clean in ("null",):
            return "", oracle_type, None
        
        fn_map = {
            "now()": "SYSTIMESTAMP",
            "current_timestamp": "SYSTIMESTAMP",
            "current_timestamp()": "SYSTIMESTAMP",
            "curdate()": "TRUNC(SYSDATE)",
            "sysdate()": "SYSDATE",
            "sysdate": "SYSDATE",
        }
            # uuid()/newid() 계열 처리
        # - Oracle SYS_GUID()는 RAW(16) 반환
        # - 컬럼이 문자열이면 RAWTOHEX(SYS_GUID())로 32자리 HEX 문자열로 맞춤
        if default_clean in ("uuid()", "uuid", "newid()", "newid", "sys_guid()", "sys_guid"):
            if "RAW" in oracle_type.upper():
                default_sql = "DEFAULT SYS_GUID()"
            else:
                # 문자열 컬럼에 안전한 기본값(32 hex)
                default_sql = "DEFAULT RAWTOHEX(SYS_GUID())"
                warn = f"DEFAULT {default_clean} → RAWTOHEX(SYS_GUID())로 치환함 (컬럼 타입={oracle_type})"
            return default_sql, oracle_type, warn

        if default_clean in fn_map:
            return f"DEFAULT {fn_map[default_clean]}", oracle_type, None

        # b'0'/b'1' 같은 비트 리터럴
        if default_clean in ("b'0'", "b'1'"):
            if "NUMBER" in oracle_type.upper():
                num = "0" if default_clean == "b'0'" else "1"
                return f"DEFAULT {num}", oracle_type, None
            warn = f"비트 리터럴 DEFAULT({default_raw})은 Oracle에서 직접 호환 어려움"
            return f"DEFAULT {default_raw}", oracle_type, warn

        # 숫자 문자열 '0', '0.00' 정규화(컬럼이 NUMBER면 따옴표 제거)
        if re.fullmatch(r"'[0-9]+(\.[0-9]+)?'", default_raw):
            if "NUMBER" in oracle_type.upper():
                num = default_raw.strip("'")
                return f"DEFAULT {num}", oracle_type, None
            # 문자 타입이면 그대로 유지
            return f"DEFAULT {default_raw}", oracle_type, None
        return f"DEFAULT {default_raw}", oracle_type, None
    
    def extract_table_comment(mysql_ddl: str) -> Optional[str]:
        """
        SHOW CREATE TABLE 결과에서 테이블 COMMENT='...' 값을 추출함.
        MySQL에서 따옴표는 \\' 또는 '' 로 섞여 나올 수 있어 둘 다 처리함.
        """
        m = re.search(r"(?is)\bcomment\s*=\s*'((?:\\'|''|[^'])*)'", mysql_ddl)
        if not m:
            return None

        raw = m.group(1)
        # MySQL escape 처리(둘 다 케어)
        raw = raw.replace("\\'", "'")
        raw = raw.replace("''", "'")
        return raw
    
    def map_mysql_type_to_oracle(mysql_type: str) -> str:
        """
        MySQL 컬럼 타입 문자열을 Oracle 타입으로 매핑함.
        - 입력 예: int, bigint, varchar(50), char(1), text, decimal(12,2),
                numeric(10,0), date, datetime, timestamp(6), tinyint(1), float, double
        - 출력 예: NUMBER, VARCHAR2(50), CHAR(1), CLOB, NUMBER(12,2),
                DATE, TIMESTAMP(6), NUMBER(1), BINARY_FLOAT, BINARY_DOUBLE
        """
        if not mysql_type:
            return "VARCHAR2(255)"

        t = mysql_type.strip().lower()

        # unsigned 제거(Oracle엔 unsigned 없으므로)
        t = re.sub(r"\bunsigned\b", "", t).strip()

        # zerofill 제거
        t = re.sub(r"\bzerofill\b", "", t).strip()

        # 타입명 + 괄호 파라미터 분리
        # ex) "decimal(12,2)" -> base="decimal", args="12,2"
        m = re.match(r"^([a-z]+)\s*(\((.*?)\))?$", t)
        if not m:
            return "VARCHAR2(255)"

        base = m.group(1)
        args = (m.group(3) or "").strip()

        # ---- 문자계열 ----
        if base in ("varchar", "nvarchar", "character varying"):
            size = args.split(",")[0].strip() if args else "255"
            return f"VARCHAR2({size})"

        if base in ("char", "nchar", "character"):
            size = args.split(",")[0].strip() if args else "1"
            return f"CHAR({size})"

        # text류 → CLOB
        if base in ("tinytext", "text", "mediumtext", "longtext"):
            return "CLOB"

        # ---- 숫자계열 ----
        if base in ("tinyint",):
            # MySQL tinyint(1)은 boolean 용도로 사용
            if args.strip() == "1":
                return "NUMBER(1)"
            return "NUMBER(3)"

        if base in ("smallint",):
            return "NUMBER(5)"

        if base in ("mediumint",):
            return "NUMBER(7)"

        if base in ("int", "integer"):
            return "NUMBER(10)"

        if base in ("bigint",):
            return "NUMBER(19)"

        if base in ("decimal", "numeric"):
            if args and "," in args:
                p, s = [x.strip() for x in args.split(",", 1)]
                return f"NUMBER({p},{s})"
            if args:
                p = args.strip()
                return f"NUMBER({p})"
            return "NUMBER"

        # float/double 매핑(원하면 NUMBER로 통일해도 됨)
        if base in ("float",):
            return "BINARY_FLOAT"

        if base in ("double", "real", "double precision"):
            return "BINARY_DOUBLE"

        # ---- 날짜/시간 ----
        if base in ("date",):
            return "DATE"

        # MySQL datetime은 Oracle에서 DATE 또는 TIMESTAMP로 선택 가능
        # 운영/이관 관점에선 TIMESTAMP가 더 안전(초/소수점 보존)
        if base in ("datetime",):
            # datetime(6) 같은 케이스
            frac = args.split(",")[0].strip() if args else None
            if frac and frac.isdigit():
                return f"TIMESTAMP({frac})"
            return "TIMESTAMP(6)"

        if base in ("timestamp",):
            frac = args.split(",")[0].strip() if args else None
            if frac and frac.isdigit():
                return f"TIMESTAMP({frac})"
            return "TIMESTAMP(6)"

        if base in ("time",):
            # MySQL TIME은 날짜 없이 시간만 → Oracle은 DATE/TIMESTAMP로 직접 대응 애매
            # 보수적으로 VARCHAR2(8~15) 권장(또는 INTERVAL DAY TO SECOND 정책)
            return "VARCHAR2(15)"

        if base in ("year",):
            return "NUMBER(4)"

        # ---- 바이너리/LOB ----
        if base in ("blob", "tinyblob", "mediumblob", "longblob"):
            return "BLOB"

        if base in ("binary", "varbinary"):
            # 길이 있으면 RAW(n) 정도로 매핑 (최대 2000)
            if args and args.strip().isdigit():
                n = int(args.strip())
                n = min(n, 2000)
                return f"RAW({n})"
            return "BLOB"

        # ---- 기타 ----
        if base in ("json",):
            # Oracle 21c+면 JSON type도 가능하지만 버전 의존 → CLOB로 보수 매핑
            return "CLOB"

        if base in ("enum", "set"):
            # enum/set은 후보값 체크 제약이 필요함. 우선 VARCHAR2로 수용.
            size = "255"
            return f"VARCHAR2({size})"

        # 못 잡는 타입은 일단 varchar로
        return "VARCHAR2(255)"
    
    # class 정의 
    @dataclass
    class ColumnSpec:
        name: str
        mysql_type: str
        nullable: bool = True
        default_raw: Optional[str] = None
        default_clean: Optional[str] = None
        comment: Optional[str] = None
        extra: str = ""  # auto_increment 등 원문 보존(필요시)
    
    @dataclass
    class KeySpec:
        name: str
        cols: List[str]
        unique: bool

    @dataclass
    class TableSpec:
        schema: Optional[str]
        name: str
        columns: List[ColumnSpec] = field(default_factory=list)
        pk_cols: List[str] = field(default_factory=list)
        keys: List[KeySpec] = field(default_factory=list)  # unique/non-unique
        table_comment: Optional[str] = None
    
    # Oracle 타입으로 변환된 결과를 담을 클래스 정의
    @dataclass
    class OracleColumnSpec:
        name: str
        ora_type: str
        nullable: bool = True
        default_sql: str = ""      # "DEFAULT ...", 없으면 ""
        comment: Optional[str] = None

    @dataclass
    class OracleTableSpec:
        schema: Optional[str]
        name: str
        columns: List[OracleColumnSpec] = field(default_factory=list)
        pk_cols: List[str] = field(default_factory=list)
        uk_list: List[Tuple[str, List[str]]] = field(default_factory=list)   # (uk_name, cols)
        ix_list: List[Tuple[str, List[str]]] = field(default_factory=list)   # (ix_name, cols)
        table_comment: Optional[str] = None

    def parse_mysql_create_table(mysql_ddl: str, table_name: str, schema: str | None = None) -> TableSpec:
        # 1) 괄호 블록 추출
        start = mysql_ddl.find('(')
        if start < 0:
            raise ValueError("DDL에서 '('를 찾지 못함")

        depth, end = 0, None
        quote, esc = None, False

        for i in range(start, len(mysql_ddl)):
            ch = mysql_ddl[i]
            if quote:
                if esc:
                    esc = False
                elif ch == '\\':
                    esc = True
                elif ch == quote:
                    quote = None
                continue
            if ch in ("'", '"', '`'):
                quote = ch
                continue
            if ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
                if depth == 0:
                    end = i
                    break
        if end is None:
            raise ValueError("DDL 괄호 매칭 실패")

        def_block = mysql_ddl[start + 1:end]
        items = split_top_level(def_block)

        spec = TableSpec(schema=schema, name=table_name)   

        for item in items:
            line = item.strip().rstrip(',')

            # PK
            if line.upper().startswith('PRIMARY KEY'):
                m = re.search(r'\((.*?)\)', line)
                if m:
                    cols = [c.strip().replace('`','') for c in m.group(1).split(',')]
                    spec.pk_cols = cols
                continue

            # KEY / UNIQUE KEY
            m = re.match(r'(?i)^(unique\s+)?key\s+`([^`]+)`\s*\((.*)\)\s*$', line)
            if m:
                is_unique = bool(m.group(1))
                key_name = m.group(2)
                cols_raw = m.group(3)

                cols = []
                for c in cols_raw.split(','):
                    c = c.strip().replace('`','')
                    c = re.sub(r'\(\s*\d+\s*\)$', '', c).strip()  # prefix len 제거
                    cols.append(c)
                spec.keys.append(KeySpec(name=key_name, cols=cols, unique=is_unique))
                continue

            # 컬럼 정의
            cm = re.match(r'`(.+?)`\s+([^\s]+(?:\([^\)]*\))?)\s*(.*)', line)
            if not cm:
                continue

            col_name, col_type, rest = cm.groups()

            default_raw, default_clean, rest_wo_default = parse_default(rest)  # helper 사용
            nullable = not ('not null' in rest_wo_default.lower())

            comment = None
            mcom = re.search(r"comment\s+'(.*?)'", rest_wo_default, re.IGNORECASE)
            if mcom:
                comment = mcom.group(1)

            

            spec.columns.append(ColumnSpec(
                name=col_name,
                mysql_type=col_type,
                nullable=nullable,
                default_raw=default_raw,
                default_clean=default_clean,
                comment=comment,
                extra=rest_wo_default
            ))
        
        spec.table_comment = extract_table_comment(mysql_ddl)

        return spec
    
    def normalize_cols(cols: List[str]) -> List[str]:
        return [c.strip().upper() for c in cols]
    
    
    def safe_ident(name: str, prefix: str = "C", max_len: int = 30) -> str:
        """
        - 영문/숫자/_ 만 남기고 대문자
        - 예약어면 prefix 붙임
        - 30자 초과면 _+해시6으로 축약
        """
        ORACLE_RESERVED = {
         "COMMENT", "NUMBER", "DATE", "ORDER", "SIZE", "GROUP", "USER", "LEVEL", "START", "END"
        }
        n = (name or "").strip()
        n = re.sub(r"[^0-9A-Za-z_]", "_", n).upper()
        if not n:
            n = f"{prefix}_COL"

        if n in ORACLE_RESERVED:
            n = f"{prefix}_{n}"

        if len(n) <= max_len:
            return n

        h = hashlib.md5(n.encode("utf-8")).hexdigest()[:6].upper()
        base = n[: max_len - 7]  # '_' + 6
        return f"{base}_{h}"
    
    def transform_column_to_oracle(col: ColumnSpec) -> tuple[OracleColumnSpec, str]:
        ora_type = map_mysql_type_to_oracle(col.mysql_type)

        default_sql = ""
        if col.default_raw:
            default_sql, ora_type, warn = map_default_to_oracle(
                col.default_raw,
                col.default_clean,
                ora_type
            )

        ora_col_name = safe_ident(col.name, prefix="C")

        ora_col = OracleColumnSpec(
            name=ora_col_name,
            ora_type=ora_type,
            nullable=col.nullable,
            default_sql=default_sql,
            comment=col.comment
        )
        return ora_col, ora_col_name


    def build_column_map(spec: TableSpec) -> dict[str, str]:
        col_map = {}
        for c in spec.columns:
            col_map[c.name.upper()] = safe_ident(c.name, prefix="C")
        return col_map


    def transform_pk(spec: TableSpec, col_map: dict[str, str]) -> list[str]:
        return [col_map.get(c.upper(), safe_ident(c, prefix="C")) for c in spec.pk_cols]


    def transform_keys(spec: TableSpec, ora_table_name: str, col_map: dict[str, str], pk_cols: list[str]):
        uk_list = []
        ix_list = []

        pk_norm = normalize_cols(pk_cols)
        uk_seq = 1
        ix_seq = 1

        for k in spec.keys:
            cols_norm = [col_map.get(c.upper(), safe_ident(c, prefix="C")) for c in k.cols]
            cols_norm = normalize_cols(cols_norm)

            if k.unique:
                if pk_norm and cols_norm == pk_norm:
                    continue
                uk_name = f"UK_{ora_table_name}_{uk_seq}".upper()[:30]
                uk_list.append((uk_name, cols_norm))
                uk_seq += 1
            else:
                ix_name = f"IX_{ora_table_name}_{ix_seq}".upper()[:30]
                ix_list.append((ix_name, cols_norm))
                ix_seq += 1

        return uk_list, ix_list


    def transform_to_oracle(spec: TableSpec) -> OracleTableSpec:
        ora_table_name = safe_ident(spec.name, prefix="T")
        col_map = build_column_map(spec)

        ora_columns = []
        for c in spec.columns:
            ora_col, _ = transform_column_to_oracle(c)
            ora_columns.append(ora_col)

        pk_cols = transform_pk(spec, col_map)
        uk_list, ix_list = transform_keys(spec, ora_table_name, col_map, pk_cols)

        ora = OracleTableSpec(
            schema=spec.schema,
            name=ora_table_name,
            columns=ora_columns,
            pk_cols=pk_cols,
            uk_list=uk_list,
            ix_list=ix_list,
            table_comment=spec.table_comment
        )
        ora.col_map = col_map
        return ora
    
    # OracleTableSpec → SQL 묶음 생성
    @dataclass
    class OracleSQLBundle:
        create_table: str
        pk_sql: Optional[str]
        uk_sqls: List[str]
        ix_sqls: List[str]
        comment_sqls: List[str]

    def list_mysql_tables(conn, schema: str) -> list[str]:
        sql = """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = %s
        AND table_type = 'BASE TABLE'
        ORDER BY table_name
        """
        cur = conn.cursor()
        cur.execute(sql, (schema,))
        return [r[0] for r in cur.fetchall()]


    def show_create_table(conn, schema: str, table: str) -> str:
        cur = conn.cursor()
        cur.execute(f"SHOW CREATE TABLE `{schema}`.`{table}`")
        row = cur.fetchone()
        if not row:
            raise RuntimeError(f"SHOW CREATE TABLE 결과 없음: {schema}.{table}")
        return row[1]  # create_stmt

    def execute_post_load(oracle_cursor, oracle_conn, bundle: OracleSQLBundle):
        if bundle.pk_sql:
            oracle_cursor.execute(bundle.pk_sql.rstrip(';'))
        for sql in bundle.uk_sqls: oracle_cursor.execute(sql.rstrip(';'))
        for sql in bundle.ix_sqls: oracle_cursor.execute(sql.rstrip(';'))
        #for sql in bundle.comment_sqls: oracle_cursor.execute(sql.rstrip(';'))
        oracle_conn.commit()

    def _fix_empty_string_for_oracle(v):
        if v is None:
            return None
        if isinstance(v, str) and v == "":
            return " "   # Oracle에서 NULL로 안 바뀌게 1칸
        return v

    LOB_TYPES = {"CLOB", "NCLOB", "BLOB", "LONG", "LONG RAW"}
    STR_TYPES = {"VARCHAR2", "CHAR", "NVARCHAR2", "NCHAR"}


    def get_target_meta(oracle_cursor, dst_owner: str, dst_table: str) -> dict:
        oracle_cursor.execute("""
            SELECT column_name, data_type, nullable
            FROM all_tab_columns
            WHERE owner = :1
            AND table_name = :2
        """, [dst_owner.upper(), dst_table.upper()])

        meta = {
            r[0].upper(): {
                "type": (r[1] or "").upper(),
                "nullable": r[2]
            }
            for r in oracle_cursor.fetchall()
        }

        if not meta:
            raise ValueError(f"Target table not found: {dst_owner}.{dst_table}")

        return meta


    def get_source_columns(first_rows: list[dict]) -> list[str]:
        if not first_rows:
            return []
        return list(first_rows[0].keys())


    def build_transfer_pairs(src_cols: list[str], col_map: dict, meta: dict) -> list[tuple[str, str]]:
        pairs = []
        for src_col in src_cols:
            dst_col = col_map.get(src_col.upper())
            if not dst_col:
                continue
            dst_col = dst_col.upper()
            if dst_col in meta:
                pairs.append((src_col, dst_col))
        return pairs


    def validate_not_null_columns(meta: dict, pairs: list[tuple[str, str]], strict_notnull: bool = True) -> None:
        if not strict_notnull:
            return

        mapped_dst = {dst for _, dst in pairs}
        missing = [
            col_name
            for col_name, info in meta.items()
            if info["nullable"] == "N" and col_name not in mapped_dst
        ]
        if missing:
            raise ValueError(f"Missing NOT NULL columns in INSERT: {missing}")


    def reorder_pairs_for_lob(pairs: list[tuple[str, str]], meta: dict, lob_last: bool = True) -> list[tuple[str, str]]:
        if not lob_last:
            return pairs

        non_lob = []
        lob = []

        for src_col, dst_col in pairs:
            if meta[dst_col]["type"] in LOB_TYPES:
                lob.append((src_col, dst_col))
            else:
                non_lob.append((src_col, dst_col))

        return non_lob + lob


    def build_insert_sql(dst_owner: str, dst_table: str, dst_cols: list[str]) -> str:
        col_str = ", ".join(dst_cols)
        bind_str = ", ".join(f":{i+1}" for i in range(len(dst_cols)))
        return f"INSERT INTO {dst_owner.upper()}.{dst_table.upper()} ({col_str}) VALUES ({bind_str})"


    def get_notnull_string_columns(dst_cols: list[str], meta: dict, empty_to_space_for_notnull: bool = True) -> set[str]:
        if not empty_to_space_for_notnull:
            return set()

        result = set()
        for dc in dst_cols:
            if meta[dc]["nullable"] == "N" and meta[dc]["type"] in STR_TYPES:
                result.add(dc)
        return result


    def convert_mysql_row_to_oracle_tuple(
        row: dict,
        pairs: list[tuple[str, str]],
        notnull_str_cols: set[str]
    ) -> tuple:
        vals = []

        for src_col, dst_col in pairs:
            v = row.get(src_col)

            # Oracle은 '' -> NULL 처리하므로, NOT NULL 문자컬럼이면 공백 1칸 보정
            if dst_col in notnull_str_cols and isinstance(v, str) and v.strip() == "":
                v = " "

            vals.append(v)

        return tuple(vals)


    def convert_batch_rows(
        rows: list[dict],
        pairs: list[tuple[str, str]],
        notnull_str_cols: set[str]
    ) -> list[tuple]:
        return [
            convert_mysql_row_to_oracle_tuple(row, pairs, notnull_str_cols)
            for row in rows
        ]


    def execute_batch_insert(oracle_cursor, insert_sql: str, data: list[tuple]) -> None:
        oracle_cursor.executemany(insert_sql, data)


    def transfer_data(
        mysql_conn,
        oracle_cursor,
        oracle_conn,
        src_schema: str,
        src_table: str,
        dst_owner: str,
        dst_table: str,
        col_map: dict,
        batch_size: int = 5000,
        commit_every: int = 10,
        empty_to_space_for_notnull: bool = True,
        lob_last: bool = True,
        strict_notnull: bool = True,
    ) -> int:
        meta = get_target_meta(oracle_cursor, dst_owner, dst_table)

        cur = mysql_conn.cursor(dictionary=True)
        cur.execute(f"SELECT * FROM `{src_schema}`.`{src_table}`")

        rows = cur.fetchmany(batch_size)
        if not rows:
            return 0

        src_cols = get_source_columns(rows)
        pairs = build_transfer_pairs(src_cols, col_map, meta)

        if not pairs:
            raise ValueError(f"No mapped columns: {src_schema}.{src_table} -> {dst_owner}.{dst_table}")

        validate_not_null_columns(meta, pairs, strict_notnull=strict_notnull)
        pairs = reorder_pairs_for_lob(pairs, meta, lob_last=lob_last)

        dst_cols = [dst for _, dst in pairs]
        insert_sql = build_insert_sql(dst_owner, dst_table, dst_cols)
        notnull_str_cols = get_notnull_string_columns(
            dst_cols,
            meta,
            empty_to_space_for_notnull=empty_to_space_for_notnull
        )

        total = 0
        batch_no = 0

        while rows:
            data = convert_batch_rows(rows, pairs, notnull_str_cols)
            execute_batch_insert(oracle_cursor, insert_sql, data)

            total += len(rows)
            batch_no += 1

            if commit_every and batch_no % commit_every == 0:
                oracle_conn.commit()

            rows = cur.fetchmany(batch_size)

        oracle_conn.commit()
        return total    

    def connect_mysql(host, port, user, password, database):
        try:
            conn = mysql.connector.connect(
                host=host,
                port=port,
                user=user,
                password=password,
                database=database
            )
            print("MySQL 연결 성공")
            return conn

        except mysql.connector.Error as e:
            print(f"[오류] MySQL 연결 실패: {e}")
            raise


    def init_oracle_client_once(lib_dir=None):
        if lib_dir:
            try:
                oracledb.init_oracle_client(lib_dir=lib_dir)
            except Exception:
                pass


    def connect_oracle(user, password, host, port, service_name=None, sid=None):
        try:
            if service_name:
                dsn = oracledb.makedsn(host, port, service_name=service_name)
            elif sid:
                dsn = oracledb.makedsn(host, port, sid=sid)
            else:
                raise ValueError("service_name 또는 sid 중 하나는 필요함")

            conn = oracledb.connect(
                user=user,
                password=password,
                dsn=dsn
            )
            print("Oracle 연결 성공")
            return conn

        except oracledb.Error as e:
            print(f"[오류] Oracle 연결 실패: {e}")
            raise

    def main():
        mysql_conn = None
        oracle_conn = None
        ora_cur = None

        try:
            init_oracle_client_once(
                lib_dir=os.getenv("ORACLE_CLIENT_DIR")
            )

            mysql_conn = connect_mysql(
                host=os.getenv("MYSQL_HOST"),  
                port=int(os.getenv("MYSQL_PORT", "3306")),
                user=os.getenv("MYSQL_USER"),
                password=os.getenv("MYSQL_PASSWORD"),
                database=os.getenv("MYSQL_DATABASE")
            )

            oracle_conn = connect_oracle(
                user=os.getenv("ORACLE_USER"),
                password=os.getenv("ORACLE_PASSWORD"),
                host=os.getenv("ORACLE_HOST"),
                port=int(os.getenv("ORACLE_PORT", "1521")),
                sid=os.getenv("ORACLE_SID")
            )

            ora_cur = oracle_conn.cursor()

            tables = list_mysql_tables(mysql_conn, os.getenv("MYSQL_USER"),)

            for t in tables:
                try:
                    ddl = show_create_table(mysql_conn, os.getenv("MYSQL_USER"), t)
                    spec = parse_mysql_create_table(ddl, table_name=t, schema=None)
                    ora_spec = transform_to_oracle(spec)

                    col_map = getattr(ora_spec, "col_map", None) or getattr(ora_spec, "_col_map", None)
                    if not col_map:
                        raise RuntimeError("col_map이 ora_spec에 없음")

                    moved = transfer_data(
                        mysql_conn=mysql_conn,
                        oracle_cursor=ora_cur,
                        oracle_conn=oracle_conn,
                        src_schema=os.getenv("MYSQL_USER"),
                        src_table=t,
                        dst_owner=os.getenv("ORACLE_USER"),
                        dst_table=ora_spec.name,
                        col_map=col_map,
                        batch_size=5000
                    )
                    print(f"[OK] {t} moved={moved}")

                except Exception as e:
                    oracle_conn.rollback()
                    print(f"[ERROR] {t}: {e}")

        except Exception as e:
            print(f"[FATAL] {e}")
            sys.exit(1)

        finally:
            if ora_cur:
                ora_cur.close()
            if oracle_conn:
                oracle_conn.close()
            if mysql_conn:
                mysql_conn.close()

    if __name__ == "__main__":
        main()

except Exception as e:
    print(f"[예기치 못한 오류] {e}")
    sys.exit(1)

