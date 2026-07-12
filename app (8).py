import streamlit as st
import pandas as pd
import re
import time
import os
import requests

from databricks import sql


# =============================================================================
# Configuration
# =============================================================================
GENIE_SPACE_ID = "01f17dc6ed411d968dfcb7441f323860"

WAREHOUSE_ID = os.environ.get(
    "DATABRICKS_WAREHOUSE_ID",
    "b3e4c62142e4997e",
)

HTTP_PATH = f"/sql/1.0/warehouses/{WAREHOUSE_ID}"

TEMP_TABLE = "ucid.ucid.ucid_temp"

SOURCE_TABLE = (
    "ucid.ucid.dw_phone_answer_calls_agent_shirut"
)

DATABRICKS_HOST = os.environ.get(
    "DATABRICKS_HOST",
    "adb-5927021645816876.16.azuredatabricks.net",
)

DATABRICKS_TOKEN = os.environ.get(
    "DATABRICKS_TOKEN",
    "",
)

BASE_URL = f"https://{DATABRICKS_HOST}"

HEADERS = {
    "Authorization": f"Bearer {DATABRICKS_TOKEN}",
    "Content-Type": "application/json",
}

JOB_ID = 695363440421512


# =============================================================================
# Streamlit Page Configuration
# =============================================================================
st.set_page_config(
    layout="wide",
    page_title="Call Center Transcription",
    page_icon="🎧",
)


# =============================================================================
# Session State Initialization
# =============================================================================
if "genie_sql" not in st.session_state:
    st.session_state["genie_sql"] = None

if "genie_text" not in st.session_state:
    st.session_state["genie_text"] = None

if "insert_success" not in st.session_state:
    st.session_state["insert_success"] = None

if "last_attachments" not in st.session_state:
    st.session_state["last_attachments"] = None

if "last_update_diagnostics" not in st.session_state:
    st.session_state["last_update_diagnostics"] = None

if "last_genie_dataframe" not in st.session_state:
    st.session_state["last_genie_dataframe"] = None


# =============================================================================
# SQL Connection
# =============================================================================
def get_sql_connection():
    """
    Create a connection to the Databricks SQL Warehouse.
    """

    if not DATABRICKS_HOST:
        raise ValueError(
            "DATABRICKS_HOST is missing."
        )

    if not WAREHOUSE_ID:
        raise ValueError(
            "DATABRICKS_WAREHOUSE_ID is missing."
        )

    if not DATABRICKS_TOKEN:
        raise ValueError(
            "DATABRICKS_TOKEN is missing. "
            "Check the Databricks App resources, secrets "
            "or environment variables."
        )

    return sql.connect(
        server_hostname=DATABRICKS_HOST,
        http_path=HTTP_PATH,
        access_token=DATABRICKS_TOKEN,
    )


def execute_direct_sql(
    sql_query: str,
) -> pd.DataFrame:
    """
    Execute a SQL statement through the configured SQL Warehouse.

    If the command returns rows, return them as a DataFrame.
    If the command does not return rows, return an empty DataFrame.
    """

    conn = get_sql_connection()

    try:
        with conn.cursor() as cursor:
            cursor.execute(sql_query)

            if cursor.description is None:
                return pd.DataFrame()

            columns = [
                description[0]
                for description in cursor.description
            ]

            rows = cursor.fetchall()

            return pd.DataFrame(
                rows,
                columns=columns,
            )

    finally:
        conn.close()


def get_sql_connection_identity() -> pd.DataFrame:
    """
    Return the identity and SQL context used by the Streamlit app.
    """

    query = """
        SELECT
            current_user() AS current_user,
            current_catalog() AS current_catalog,
            current_schema() AS current_schema
    """

    return execute_direct_sql(query)


# =============================================================================
# Permission Checks
# =============================================================================
def run_permission_checks() -> pd.DataFrame:
    """
    Run non-destructive permission checks using fully qualified table names.

    This function does not execute:
    USE CATALOG, USE SCHEMA, TRUNCATE, INSERT, UPDATE or DELETE.
    """

    tests = [
        {
            "test_name": "Connection identity",
            "sql": """
                SELECT
                    current_user() AS current_user,
                    current_catalog() AS current_catalog,
                    current_schema() AS current_schema
            """,
        },
        {
            "test_name": "SELECT source table",
            "sql": f"""
                SELECT
                    StartDateTime,
                    UCID
                FROM {SOURCE_TABLE}
                LIMIT 1
            """,
        },
        {
            "test_name": "SELECT target table",
            "sql": f"""
                SELECT
                    call_date,
                    UCID
                FROM {TEMP_TABLE}
                LIMIT 1
            """,
        },
        {
            "test_name": "DESCRIBE target table",
            "sql": f"DESCRIBE TABLE {TEMP_TABLE}",
        },
        {
            "test_name": "SHOW GRANTS target table",
            "sql": f"SHOW GRANTS ON TABLE {TEMP_TABLE}",
        },
    ]

    results = []
    conn = get_sql_connection()

    try:
        with conn.cursor() as cursor:
            for test in tests:
                test_name = test["test_name"]
                sql_statement = test["sql"].strip()
                started_at = time.time()

                try:
                    cursor.execute(sql_statement)

                    if cursor.description is not None:
                        columns = [
                            description[0]
                            for description in cursor.description
                        ]

                        rows = cursor.fetchmany(10)

                        if rows:
                            preview_df = pd.DataFrame(
                                rows,
                                columns=columns,
                            )

                            data_preview = preview_df.to_json(
                                orient="records",
                                force_ascii=False,
                                default_handler=str,
                            )
                        else:
                            data_preview = (
                                "Command completed successfully; "
                                "no rows returned."
                            )
                    else:
                        data_preview = "Command completed successfully."

                    results.append(
                        {
                            "בדיקה": test_name,
                            "סטטוס": "✅ הצליח",
                            "זמן בשניות": round(
                                time.time() - started_at,
                                3,
                            ),
                            "SQL": sql_statement,
                            "תוצאה / שגיאה": data_preview,
                        }
                    )

                except Exception as error:
                    results.append(
                        {
                            "בדיקה": test_name,
                            "סטטוס": "❌ נכשל",
                            "זמן בשניות": round(
                                time.time() - started_at,
                                3,
                            ),
                            "SQL": sql_statement,
                            "תוצאה / שגיאה": str(error),
                        }
                    )

    finally:
        conn.close()

    return pd.DataFrame(results)
# =============================================================================
# SQL Utilities
# =============================================================================
def remove_limit(
    sql_text: str,
) -> str:
    """
    Keep SQL exactly as generated by Genie.
    """

    if not sql_text:
        return ""

    return sql_text.strip()


def normalize_dataframe_columns(
    df: pd.DataFrame,
):
    """
    Locate the date and UCID columns in the DataFrame.

    Returns:
        call_date_col, ucid_col
    """

    column_map = {
        str(column).strip().lower(): column
        for column in df.columns
    }

    ucid_col = column_map.get("ucid")

    call_date_col = next(
        (
            column_map[column_name]
            for column_name in [
                "call_date",
                "startdatetime",
                "start_date_time",
                "start_date",
            ]
            if column_name in column_map
        ),
        None,
    )

    if ucid_col is None:
        raise ValueError(
            "עמודת UCID לא נמצאה. "
            f"העמודות שהתקבלו: {list(df.columns)}"
        )

    if call_date_col is None:
        raise ValueError(
            "עמודת תאריך לא נמצאה. "
            "נדרשת אחת מהעמודות: "
            "call_date, StartDateTime, "
            "start_date_time או start_date. "
            f"העמודות שהתקבלו: {list(df.columns)}"
        )

    return call_date_col, ucid_col


# =============================================================================
# Genie API
# =============================================================================
def query_genie(
    question: str,
):
    """
    Send a question to the Genie space and poll for results.

    Returns:
        result_data,
        text_response,
        sql_text,
        error
    """

    if not DATABRICKS_TOKEN:
        return (
            None,
            None,
            None,
            "DATABRICKS_TOKEN is missing.",
        )

    start_url = (
        f"{BASE_URL}/api/2.0/genie/spaces/"
        f"{GENIE_SPACE_ID}/start-conversation"
    )

    try:
        response = requests.post(
            start_url,
            headers=HEADERS,
            json={"content": question},
            timeout=60,
        )
    except requests.RequestException as error:
        return (
            None,
            None,
            None,
            f"Start conversation request failed: {error}",
        )

    if response.status_code != 200:
        return (
            None,
            None,
            None,
            (
                "Start conversation failed: "
                f"{response.status_code} - {response.text}"
            ),
        )

    try:
        start_data = response.json()

        conversation_id = (
            start_data["conversation"]["id"]
        )

        message_id = (
            start_data["message"]["id"]
        )

    except (
        KeyError,
        TypeError,
        ValueError,
    ) as error:
        return (
            None,
            None,
            None,
            (
                "Unexpected response from Genie when "
                f"starting conversation: {error}. "
                f"Response: {response.text}"
            ),
        )

    max_attempts = 90
    poll_interval_seconds = 2
    message_data = None

    message_url = (
        f"{BASE_URL}/api/2.0/genie/spaces/"
        f"{GENIE_SPACE_ID}/conversations/"
        f"{conversation_id}/messages/{message_id}"
    )

    for _ in range(max_attempts):
        try:
            message_response = requests.get(
                message_url,
                headers=HEADERS,
                timeout=60,
            )
        except requests.RequestException as error:
            return (
                None,
                None,
                None,
                f"Polling request failed: {error}",
            )

        if message_response.status_code != 200:
            return (
                None,
                None,
                None,
                (
                    "Poll failed: "
                    f"{message_response.status_code} - "
                    f"{message_response.text}"
                ),
            )

        try:
            message_data = message_response.json()
        except ValueError:
            return (
                None,
                None,
                None,
                (
                    "Genie polling response was not "
                    "valid JSON."
                ),
            )

        status = str(
            message_data.get("status", "")
        ).upper()

        if status == "COMPLETED":
            break

        if status in {
            "FAILED",
            "CANCELLED",
        }:
            error_message = message_data.get(
                "error",
                "Query failed.",
            )

            return (
                None,
                None,
                None,
                (
                    "Genie returned an error: "
                    f"{error_message}"
                ),
            )

        time.sleep(poll_interval_seconds)

    else:
        return (
            None,
            None,
            None,
            (
                "Timeout: Genie did not respond "
                "within the allowed time."
            ),
        )

    attachments = message_data.get(
        "attachments",
        [],
    )

    st.session_state["last_attachments"] = (
        attachments
    )

    if not attachments:
        return (
            None,
            None,
            None,
            "Genie did not return any attachments.",
        )

    attachment_id = None
    sql_text = None
    text_content = None

    for attachment in attachments:
        query_object = attachment.get("query")

        if query_object:
            attachment_id = attachment.get("id")

            if isinstance(query_object, dict):
                sql_text = (
                    query_object.get("query")
                    or query_object.get("statement")
                    or query_object.get("content")
                )

            elif isinstance(query_object, str):
                sql_text = query_object

            break

    for attachment in attachments:
        text_object = attachment.get("text")

        if text_object:
            if isinstance(text_object, dict):
                text_content = text_object.get(
                    "content",
                    "",
                )

            elif isinstance(text_object, str):
                text_content = text_object

    if not attachment_id:
        return (
            None,
            text_content,
            sql_text,
            None,
        )

    result_url = (
        f"{BASE_URL}/api/2.0/genie/spaces/"
        f"{GENIE_SPACE_ID}/conversations/"
        f"{conversation_id}/messages/{message_id}/"
        f"query-result/{attachment_id}"
    )

    try:
        result_response = requests.get(
            result_url,
            headers=HEADERS,
            timeout=120,
        )
    except requests.RequestException as error:
        return (
            None,
            text_content,
            sql_text,
            f"Query result request failed: {error}",
        )

    if result_response.status_code != 200:
        return (
            None,
            text_content,
            sql_text,
            (
                "Query result failed: "
                f"{result_response.status_code} - "
                f"{result_response.text}"
            ),
        )

    try:
        result_data = result_response.json()
    except ValueError:
        return (
            None,
            text_content,
            sql_text,
            "Genie query result was not valid JSON.",
        )

    return (
        result_data,
        text_content,
        sql_text,
        None,
    )


def parse_genie_results(
    result_data: dict,
) -> pd.DataFrame:
    """
    Parse Genie query results into a pandas DataFrame.
    """

    if not result_data:
        return pd.DataFrame()

    statement = result_data.get(
        "statement_response",
        result_data,
    )

    manifest = statement.get(
        "manifest",
        {},
    )

    schema = manifest.get(
        "schema",
        {},
    )

    columns = schema.get(
        "columns",
        [],
    )

    result = statement.get(
        "result",
        {},
    )

    data_array = result.get(
        "data_array",
        [],
    )

    if columns and data_array:
        column_names = [
            column.get(
                "name",
                f"col_{index}",
            )
            for index, column
            in enumerate(columns)
        ]

        return pd.DataFrame(
            data_array,
            columns=column_names,
        )

    columns_flat = result_data.get(
        "columns",
        [],
    )

    data_flat = result_data.get(
        "data",
        [],
    )

    if columns_flat and data_flat:
        column_names = [
            column.get(
                "name",
                f"col_{index}",
            )
            for index, column
            in enumerate(columns_flat)
        ]

        return pd.DataFrame(
            data_flat,
            columns=column_names,
        )

    return pd.DataFrame()


# =============================================================================
# Target Table Update
# =============================================================================
def update_temp_table(df: pd.DataFrame) -> dict:
    """
    Validate the DataFrame, truncate the target table and insert rows.

    All table references use fully qualified names.
    No USE CATALOG or USE SCHEMA commands are executed.
    """

    diagnostics = {
        "executing_user": None,
        "current_catalog": None,
        "current_schema": None,
        "input_rows": len(df),
        "valid_rows": 0,
        "dropped_rows": 0,
        "inserted_rows": 0,
        "completed_stages": [],
    }

    # Validate before truncating
    if df is None or df.empty:
        raise ValueError(
            "ה-DataFrame ריק. הטבלה לא רוקנה ולא בוצע INSERT."
        )

    call_date_col, ucid_col = normalize_dataframe_columns(df)

    clean_df = df[
        [call_date_col, ucid_col]
    ].copy()

    clean_df = clean_df.dropna(
        subset=[call_date_col, ucid_col]
    )

    clean_df[ucid_col] = (
        clean_df[ucid_col]
        .astype(str)
        .str.strip()
    )

    clean_df = clean_df[
        clean_df[ucid_col] != ""
    ]

    clean_df = clean_df.drop_duplicates(
        subset=[call_date_col, ucid_col]
    )

    if clean_df.empty:
        raise ValueError(
            "לאחר ניקוי ערכי NULL, ערכים ריקים וכפילויות "
            "לא נותרו רשומות. הטבלה לא רוקנה."
        )

    diagnostics["valid_rows"] = len(clean_df)
    diagnostics["dropped_rows"] = len(df) - len(clean_df)

    diagnostics["completed_stages"].append(
        "DataFrame validation completed"
    )

    conn = get_sql_connection()

    try:
        with conn.cursor() as cursor:

            # ================================================================
            # Stage 1: Identify connection identity
            # ================================================================
            try:
                cursor.execute(
                    """
                    SELECT
                        current_user() AS current_user,
                        current_catalog() AS current_catalog,
                        current_schema() AS current_schema
                    """
                )

                identity_row = cursor.fetchone()

                diagnostics["executing_user"] = identity_row[0]
                diagnostics["current_catalog"] = identity_row[1]
                diagnostics["current_schema"] = identity_row[2]

                diagnostics["completed_stages"].append(
                    "Connection identity retrieved"
                )

            except Exception as error:
                raise RuntimeError(
                    "שלב זיהוי זהות חיבור ה-SQL נכשל. "
                    f"שגיאה מקורית: {error}"
                ) from error

            executing_user = diagnostics["executing_user"]

            # ================================================================
            # Stage 2: Verify SELECT access
            # ================================================================
            try:
                cursor.execute(
                    f"""
                    SELECT
                        call_date,
                        UCID
                    FROM {TEMP_TABLE}
                    LIMIT 1
                    """
                )

                cursor.fetchall()

                diagnostics["completed_stages"].append(
                    f"SELECT verified on {TEMP_TABLE}"
                )

            except Exception as error:
                raise PermissionError(
                    f"אין הרשאת SELECT על הטבלה `{TEMP_TABLE}`. "
                    f"הזהות המחוברת בפועל: {executing_user}. "
                    f"שגיאה מקורית: {error}"
                ) from error

            # ================================================================
            # Stage 3: TRUNCATE
            # ================================================================
            try:
                cursor.execute(
                    f"TRUNCATE TABLE {TEMP_TABLE}"
                )

                diagnostics["completed_stages"].append(
                    f"TRUNCATE completed on {TEMP_TABLE}"
                )

            except Exception as error:
                raise PermissionError(
                    f"TRUNCATE נכשל על הטבלה `{TEMP_TABLE}`. "
                    f"הזהות המחוברת בפועל: {executing_user}. "
                    "בדוק הרשאת MODIFY על טבלת היעד. "
                    f"שגיאה מקורית: {error}"
                ) from error

            # ================================================================
            # Stage 4: INSERT in batches
            # ================================================================
            batch_size = 500

            for batch_number, start_index in enumerate(
                range(0, len(clean_df), batch_size),
                start=1,
            ):
                batch_df = clean_df.iloc[
                    start_index:start_index + batch_size
                ]

                values = []

                for _, row in batch_df.iterrows():
                    call_date_value = str(
                        row[call_date_col]
                    ).replace(
                        "'",
                        "''",
                    )

                    ucid_value = str(
                        row[ucid_col]
                    ).replace(
                        "'",
                        "''",
                    )

                    values.append(
                        f"('{call_date_value}', '{ucid_value}')"
                    )

                values_sql = ", ".join(values)

                insert_sql = f"""
                    INSERT INTO {TEMP_TABLE}
                    (
                        call_date,
                        UCID
                    )
                    VALUES
                        {values_sql}
                """

                try:
                    cursor.execute(insert_sql)
                    diagnostics["inserted_rows"] += len(batch_df)

                except Exception as error:
                    first_row = start_index + 1
                    last_row = start_index + len(batch_df)

                    raise RuntimeError(
                        "שלב INSERT נכשל. "
                        f"Batch מספר: {batch_number}. "
                        f"טווח רשומות: {first_row}-{last_row}. "
                        "מספר הרשומות שכבר הוכנסו: "
                        f"{diagnostics['inserted_rows']}. "
                        f"הזהות המחוברת בפועל: {executing_user}. "
                        f"שגיאה מקורית: {error}"
                    ) from error

            diagnostics["completed_stages"].append(
                f"INSERT completed: "
                f"{diagnostics['inserted_rows']} rows"
            )

            return diagnostics

    finally:
        conn.close()


# =============================================================================
# Transcription Job
# =============================================================================
def trigger_transcription_job() -> int:
    """
    Trigger the transcription Databricks job and return the run_id.
    """

    url = (
        f"https://{DATABRICKS_HOST}"
        "/api/2.1/jobs/run-now"
    )

    response = requests.post(
        url,
        headers=HEADERS,
        json={"job_id": JOB_ID},
        timeout=60,
    )

    response.raise_for_status()

    return response.json()["run_id"]


def wait_for_job_completion(run_id: int) -> str:
    """
    Poll the job run until it reaches a terminal state.

    Returns the result_state: SUCCESS, FAILED, TIMEDOUT, or CANCELED.
    """

    status_url = (
        f"https://{DATABRICKS_HOST}"
        "/api/2.1/jobs/runs/get"
    )

    terminal_states = {
        "TERMINATED",
        "SKIPPED",
        "INTERNAL_ERROR",
    }

    while True:

        response = requests.get(
            status_url,
            headers=HEADERS,
            params={"run_id": run_id},
            timeout=60,
        )

        response.raise_for_status()

        state = response.json()["state"]

        life_cycle_state = state.get(
            "life_cycle_state",
            "",
        )

        if life_cycle_state in terminal_states:
            return state.get(
                "result_state",
                life_cycle_state,
            )

        time.sleep(10)


# =============================================================================
# User Interface
# =============================================================================
st.header("🎧 Call Center Agent Analytics")

st.subheader(
    "בחירת אוכלוסייה לתמלול"
)

st.markdown("---")


# =============================================================================
# Connection and Permission Debug
# =============================================================================
with st.expander(
    "🔐 בדיקת זהות והרשאות Databricks",
    expanded=False,
):
    st.caption(
        "הבדיקות משתמשות באותו חיבור SQL שבו "
        "משתמשת האפליקציה. אזור הבדיקות אינו מבצע "
        "TRUNCATE, INSERT, UPDATE או DELETE."
    )

    st.markdown("#### הגדרות החיבור")

    safe_environment_info = {
        "Databricks host": DATABRICKS_HOST,
        "Warehouse ID": WAREHOUSE_ID,
        "HTTP path": HTTP_PATH,
        "Target table": TEMP_TABLE,
        "Source table": SOURCE_TABLE,
        "Token exists": bool(DATABRICKS_TOKEN),
        "Token length": (
            len(DATABRICKS_TOKEN)
            if DATABRICKS_TOKEN
            else 0
        ),
    }

    # The actual token is never displayed
    st.json(safe_environment_info)

    identity_column, permissions_column = (
        st.columns(2)
    )

    with identity_column:
        check_identity_clicked = st.button(
            "👤 בדוק זהות חיבור",
            key="check_connection_identity",
            use_container_width=True,
        )

    with permissions_column:
        check_permissions_clicked = st.button(
            "🧪 הרץ את כל בדיקות ההרשאה",
            key="run_permission_checks",
            use_container_width=True,
        )

    if check_identity_clicked:
        with st.spinner(
            "בודק את זהות חיבור ה-SQL..."
        ):
            try:
                identity_df = (
                    get_sql_connection_identity()
                )

                st.success(
                    "✅ החיבור ל-Databricks הצליח"
                )

                st.dataframe(
                    identity_df,
                    use_container_width=True,
                    hide_index=True,
                )

                if not identity_df.empty:
                    current_user_value = str(
                        identity_df.iloc[0][
                            "current_user"
                        ]
                    )

                    st.info(
                        "הזהות שמבצעת בפועל את "
                        "פקודות ה-SQL היא: "
                        f"`{current_user_value}`"
                    )

            except Exception as error:
                st.error(
                    "❌ בדיקת זהות החיבור נכשלה"
                )

                st.exception(error)

    if check_permissions_clicked:
        with st.spinner(
            "מריץ בדיקות הרשאות..."
        ):
            try:
                permissions_df = (
                    run_permission_checks()
                )

                failed_tests = permissions_df[
                    permissions_df[
                        "סטטוס"
                    ].str.contains(
                        "נכשל",
                        na=False,
                    )
                ]

                if failed_tests.empty:
                    st.success(
                        "✅ כל בדיקות הזהות "
                        "וההרשאות הצליחו"
                    )
                else:
                    st.error(
                        "❌ נכשלו "
                        f"{len(failed_tests)} בדיקות"
                    )

                st.dataframe(
                    permissions_df,
                    use_container_width=True,
                    hide_index=True,
                    column_config={
                        "בדיקה": (
                            st.column_config.TextColumn(
                                "בדיקה",
                                width="medium",
                            )
                        ),
                        "סטטוס": (
                            st.column_config.TextColumn(
                                "סטטוס",
                                width="small",
                            )
                        ),
                        "זמן בשניות": (
                            st.column_config.NumberColumn(
                                "זמן בשניות",
                                format="%.3f",
                            )
                        ),
                        "SQL": (
                            st.column_config.TextColumn(
                                "SQL",
                                width="large",
                            )
                        ),
                        "תוצאה / שגיאה": (
                            st.column_config.TextColumn(
                                "תוצאה / שגיאה",
                                width="large",
                            )
                        ),
                    },
                )

                if not failed_tests.empty:
                    st.markdown(
                        "#### פירוט הבדיקות שנכשלו"
                    )

                    for _, failed_test in (
                        failed_tests.iterrows()
                    ):
                        st.error(
                            f"{failed_test['בדיקה']}: "
                            f"{failed_test['תוצאה / שגיאה']}"
                        )

            except Exception as error:
                st.error(
                    "❌ לא ניתן היה להשלים "
                    "את בדיקות ההרשאה"
                )

                st.exception(error)


st.markdown("---")


# =============================================================================
# Application Tabs
# =============================================================================
tab_genie, tab_direct = st.tabs(
    [
        "🤖 חיפוש חכם (Genie)",
        "📝 SQL ישיר",
    ]
)


# =============================================================================
# TAB 1: Genie Search
# =============================================================================
with tab_genie:
    user_query = st.text_area(
        "תאר את האוכלוסייה שברצונך לתמלל:",
        placeholder=(
            "לדוגמה: כל השיחות מהשבוע האחרון "
            "עם זמן המתנה מעל 5 דקות"
        ),
        height=100,
        key="genie_query",
    )

    search_clicked = st.button(
        "🔍 חפש",
        type="primary",
        key="genie_btn",
    )

    # =========================================================================
    # Search through Genie
    # =========================================================================
    if search_clicked:
        if not user_query.strip():
            st.warning(
                "⚠️ יש להזין תיאור של האוכלוסייה."
            )

        else:
            st.session_state["insert_success"] = None

            st.session_state[
                "last_update_diagnostics"
            ] = None

            st.session_state[
                "last_genie_dataframe"
            ] = None

            with st.spinner(
    "🤖 מחפש נתונים ב-Genie..."
):

                
                full_question = f"""
                Generate and execute a SQL query.

                Source table:
                {SOURCE_TABLE}

                Requirements:

                - Return only StartDateTime and UCID.
                - StartDateTime must not be NULL.
                - UCID must not be NULL.
                - Respect any row limit requested by the user.
                - If the user asks for:
                * first N rows
                * top N rows
                * limit N rows
                * sample rows
                then the SQL must contain the corresponding LIMIT/TOP clause.
                - Return both the SQL and the query results.

                User request:
                {user_query}
                """

                (
                    result_data,
                    text_response,
                    sql_text,
                    error,
                ) = query_genie(full_question)

            if error:
                st.error(
                    f"❌ {error}"
                )

                st.session_state["genie_sql"] = None
                st.session_state["genie_text"] = None

            elif result_data:
                genie_df = parse_genie_results(
                    result_data
                )

                if genie_df.empty:
                    st.info(
                        "ℹ️ Genie לא החזיר "
                        "תוצאות מובנות."
                    )

                    if sql_text:
                        st.session_state["genie_sql"] = (
                            remove_limit(sql_text)
                        )

                    if text_response:
                        st.session_state["genie_text"] = (
                            text_response
                        )

                else:
                    st.session_state[
                        "last_genie_dataframe"
                    ] = genie_df

                    st.session_state["genie_sql"] = None

                    st.session_state["genie_text"] = (
                        text_response
                    )

            elif sql_text:
                st.session_state["genie_sql"] = (
                    remove_limit(sql_text)
                )

                st.session_state["genie_text"] = (
                    text_response
                )

            elif text_response:
                st.session_state["genie_text"] = (
                    text_response
                )

                st.session_state["genie_sql"] = None

            else:
                st.warning(
                    "⚠️ Genie לא החזיר תוצאות. "
                    "אפשר לנסות בטאב SQL ישיר."
                )

                st.session_state["genie_sql"] = None
                st.session_state["genie_text"] = None

    # =========================================================================
    # Display Genie text
    # =========================================================================
    if st.session_state.get("genie_text"):
        st.info(
            st.session_state["genie_text"]
        )

    # =========================================================================
    # Display structured Genie results
    # =========================================================================
    genie_result_df = st.session_state.get(
        "last_genie_dataframe"
    )

    if (
        isinstance(genie_result_df, pd.DataFrame)
        and not genie_result_df.empty
    ):
        st.success(
            f"✅ נמצאו {len(genie_result_df):,} רשומות"
        )

        st.dataframe(
            genie_result_df,
            use_container_width=True,
            height=400,
        )

        st.warning(
            "הפעולה הבאה תרוקן את טבלת היעד "
            f"`{TEMP_TABLE}` ותכניס את התוצאות."
        )

        if st.button(
            "✅ אשר תוצאות Genie והכנס לטבלה",
            type="primary",
            key="confirm_genie_dataframe",
        ):
            try:
                with st.spinner(
                    "🔄 מרוקן את טבלת היעד "
                    "ומכניס את הנתונים..."
                ):
                    diagnostics = update_temp_table(
                        genie_result_df
                    )

                    st.session_state[
                        "last_update_diagnostics"
                    ] = diagnostics

                    st.session_state[
                        "last_genie_dataframe"
                    ] = None

                    st.session_state["genie_text"] = None

                with st.spinner(
                    "🚀 מפעיל תהליך תמלול..."
                ):
                    run_id = trigger_transcription_job()

                    result = wait_for_job_completion(
                        run_id
                    )

                if result == "SUCCESS":
                    st.session_state[
                        "insert_success"
                    ] = "✅ כל השיחות תומללו בהצלחה"
                else:
                    st.session_state[
                        "insert_success"
                    ] = (
                        f"⚠️ הטבלה עודכנה אך התמלול "
                        f"נכשל. סטטוס: {result}"
                    )

                st.rerun()

            except Exception as error:
                st.error(
                    f"❌ הפעולה נכשלה: {error}"
                )

                st.exception(error)

    # =========================================================================
    # Display generated SQL
    # =========================================================================
    if st.session_state.get("genie_sql"):
        st.markdown(
            "**SQL שנוצר על ידי Genie, ללא LIMIT:**"
        )

        st.code(
            st.session_state["genie_sql"],
            language="sql",
        )

        st.warning(
            "הפעולה הבאה תריץ את השאילתה, "
            f"תרוקן את `{TEMP_TABLE}` "
            "ותכניס את כל התוצאות."
        )

        if st.button(
            "✅ אשר אוכלוסייה והכנס לטבלה",
            type="primary",
            key="confirm_population",
        ):
            try:
                with st.spinner(
                    "🔄 מריץ שאילתה, מרוקן טבלה "
                    "ומכניס נתונים..."
                ):
                    population_df = execute_direct_sql(
                        st.session_state["genie_sql"]
                    )

                    if population_df.empty:
                        st.warning(
                            "⚠️ השאילתה לא החזירה "
                            "תוצאות. הטבלה לא רוקנה."
                        )
                        proceed = False

                    else:
                        st.success(
                            "✅ נמצאו "
                            f"{len(population_df):,} רשומות"
                        )

                        st.dataframe(
                            population_df,
                            use_container_width=True,
                            height=300,
                        )

                        diagnostics = update_temp_table(
                            population_df
                        )

                        st.session_state[
                            "last_update_diagnostics"
                        ] = diagnostics

                        st.session_state[
                            "genie_sql"
                        ] = None

                        st.session_state[
                            "genie_text"
                        ] = None

                        proceed = True

                if proceed:
                    with st.spinner(
                        "🚀 מפעיל תהליך תמלול..."
                    ):
                        run_id = trigger_transcription_job()

                        result = wait_for_job_completion(
                            run_id
                        )

                    if result == "SUCCESS":
                        st.session_state[
                            "insert_success"
                        ] = "✅ כל השיחות תומללו בהצלחה"
                    else:
                        st.session_state[
                            "insert_success"
                        ] = (
                            f"⚠️ הטבלה עודכנה אך התמלול "
                            f"נכשל. סטטוס: {result}"
                        )

                    st.rerun()

            except Exception as error:
                st.error(
                    f"❌ הפעולה נכשלה: {error}"
                )

                st.exception(error)

    # =========================================================================
    # Success and diagnostics
    # =========================================================================
    if st.session_state.get("insert_success"):
        st.success(
            st.session_state["insert_success"]
        )

    if st.session_state.get(
        "last_update_diagnostics"
    ):
        with st.expander(
            "📋 פירוט תהליך עדכון הטבלה",
            expanded=False,
        ):
            st.json(
                st.session_state[
                    "last_update_diagnostics"
                ]
            )

    # =========================================================================
    # Genie technical response
    # =========================================================================
    if st.session_state.get("last_attachments"):
        with st.expander(
            "🔧 Debug: Genie Response",
            expanded=False,
        ):
            st.json(
                st.session_state[
                    "last_attachments"
                ]
            )


# =============================================================================
# TAB 2: Direct SQL
# =============================================================================
with tab_direct:
    st.markdown(
        f"הזן תנאי `WHERE` לטבלה `{SOURCE_TABLE}`. "
        "אין להקליד את המילה `WHERE` עצמה."
    )

    st.caption(
        "עמודות לדוגמה: StartDateTime, UCID, "
        "Area_Name, Department_Name, agent_name."
    )

    where_clause = st.text_area(
        "תנאי WHERE, ללא המילה WHERE:",
        placeholder=(
            "Area_Name = 'שירות רכב אלמנטרי' "
            "AND StartDateTime >= '2026-01-01'"
        ),
        height=100,
        key="direct_where",
    )

    limit_val = st.number_input(
        "מספר שורות מקסימלי:",
        min_value=10,
        max_value=50000,
        value=1000,
        step=100,
        key="direct_limit",
    )

    if where_clause.strip():
        direct_query = (
            "SELECT "
            "StartDateTime, "
            "UCID "
            f"FROM {SOURCE_TABLE} "
            f"WHERE {where_clause.strip()} "
            f"LIMIT {int(limit_val)}"
        )
    else:
        direct_query = (
            "SELECT "
            "StartDateTime, "
            "UCID "
            f"FROM {SOURCE_TABLE} "
            f"LIMIT {int(limit_val)}"
        )

    st.markdown("**השאילתה שתורץ:**")

    st.code(
        direct_query,
        language="sql",
    )

    run_direct = st.button(
        "▶️ הרץ שאילתה ועדכן טבלה",
        type="primary",
        key="direct_btn",
    )

    if run_direct:
        st.session_state["insert_success"] = None

        st.session_state[
            "last_update_diagnostics"
        ] = None

        with st.spinner(
            "מריץ את השאילתה..."
        ):
            try:
                direct_df = execute_direct_sql(
                    direct_query
                )

                if direct_df.empty:
                    st.info(
                        "ℹ️ לא נמצאו תוצאות. "
                        "טבלת היעד לא רוקנה."
                    )

                else:
                    st.success(
                        f"✅ נמצאו {len(direct_df):,} רשומות"
                    )

                    st.dataframe(
                        direct_df,
                        use_container_width=True,
                        height=400,
                    )

                    with st.spinner(
                        f"🔄 מעדכן את `{TEMP_TABLE}`..."
                    ):
                        diagnostics = update_temp_table(
                            direct_df
                        )

                    st.session_state[
                        "last_update_diagnostics"
                    ] = diagnostics

                    st.session_state[
                        "insert_success"
                    ] = (
                        f"🎉 הטבלה `{TEMP_TABLE}` "
                        "עודכנה בהצלחה עם "
                        f"{diagnostics['inserted_rows']:,} "
                        "רשומות. "
                        "הזהות המבצעת: "
                        f"{diagnostics['executing_user']}"
                    )

                    st.success(
                        st.session_state[
                            "insert_success"
                        ]
                    )

            except Exception as error:
                st.error(
                    f"❌ הפעולה נכשלה: {error}"
                )

                st.exception(error)

    if st.session_state.get(
        "last_update_diagnostics"
    ):
        with st.expander(
            "📋 פירוט תהליך העדכון הישיר",
            expanded=False,
        ):
            st.json(
                st.session_state[
                    "last_update_diagnostics"
                ]
            )