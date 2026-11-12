import streamlit as st

import airflow_client
import monitor
from settings import ETL_DAG_ID, INCOMING_DIR, LAYER_SCHEMAS, RESET_DAG_ID

TASK_COLUMNS = ["dag_id", "task_id", "state", "try_number", "start_date", "end_date", "duration"]


def show_run(run_id: str) -> list[dict]:
    dags, tasks = monitor.run_details(run_id)
    st.dataframe(dags, hide_index=True, use_container_width=True)
    with st.expander(f"Taskok ({len(tasks)})"):
        st.dataframe(tasks, column_order=TASK_COLUMNS, hide_index=True, use_container_width=True)
    steps = monitor.run_steps(run_id)
    with st.expander(f"ETL lépések ({len(steps)})"):
        st.dataframe(steps, hide_index=True, use_container_width=True)
    return tasks


@st.fragment(run_every=5)
def load_panel():
    busy = monitor.is_busy()
    if busy:
        st.info("Betöltés vagy visszaállítás fut, addig nem lehet szállítani és indítani.")

    st.subheader("Szállítmányok")
    for folder in monitor.batch_folders():
        batch = monitor.describe(folder)
        name_col, date_col, button_col = st.columns([2, 2, 1])
        name_col.write(f"**{folder.name}** ({len(batch['files'])} fájl)")
        date_col.write(f"snapshot_date: {batch['snapshot_date']}")
        if button_col.button("Szállítás", key=f"deliver_{folder.name}", disabled=busy):
            monitor.deliver(folder)
            st.rerun()

    st.subheader("Landing zone")
    incoming = monitor.describe(INCOMING_DIR)
    if incoming["files"]:
        st.write(f"{len(incoming['files'])} fájl, snapshot_date: {incoming['snapshot_date']}")
    else:
        st.write("Üres, nincs leszállított adat.")
    if st.button("Betöltés indítása", type="primary", disabled=busy or not incoming["files"]):
        airflow_client.trigger_dag(ETL_DAG_ID)
        st.rerun()

    st.subheader("Utolsó betöltés")
    runs = airflow_client.list_dag_runs(ETL_DAG_ID, limit=1)
    if runs:
        st.write(f"`{runs[0]['dag_run_id']}`: **{runs[0]['state']}**")
        show_run(runs[0]["dag_run_id"])
    else:
        st.write("Még nem volt betöltés.")


def load_page():
    st.title("Betöltés")
    load_panel()


def runs_page():
    st.title("Futások")
    runs = monitor.list_runs(20)
    if not runs:
        st.write("Még nem volt betöltés.")
        return
    st.dataframe(runs, hide_index=True, use_container_width=True)

    run_id = st.selectbox("Futás", [run["run_id"] for run in runs])
    tasks = show_run(run_id)

    st.subheader("Task log")
    started = [task for task in tasks if task["try_number"] >= 1]
    task = st.selectbox(
        "Task",
        started,
        format_func=lambda task: f"{task['dag_id']} / {task['task_id']} ({task['state']})",
    )
    if task:
        st.code(
            monitor.task_log(task["dag_id"], task["dag_run_id"], task["task_id"], task["try_number"]),
            language=None,
        )


def layers_page():
    st.title("Rétegek")
    tables = monitor.layer_tables()
    schema = st.radio("Réteg", LAYER_SCHEMAS, horizontal=True)
    layer = [table for table in tables if table["schema"] == schema]
    st.dataframe(layer, column_order=["table", "type", "rows"], hide_index=True)

    table = st.selectbox("Tábla", [table["table"] for table in layer])
    if table:
        rows = monitor.table_rows(schema, table)
        st.caption(f"{schema}.{table}: {len(rows)} sor")
        st.dataframe(rows, hide_index=True, use_container_width=True)


def quality_page():
    st.title("Adatminőség")

    if monitor.dwh_loaded():
        st.subheader("Eladások egyeztetése")
        counts = monitor.sales_reconciliation()
        hst_col, fact_col, rejected_col = st.columns(3)
        hst_col.metric("hst.sales", counts["hst_sales"])
        fact_col.metric("dwh.fact_sales", counts["fact_sales"])
        rejected_col.metric("dwh.rejected_sales", counts["rejected_sales"])
        difference = counts["hst_sales"] - counts["fact_sales"] - counts["rejected_sales"]
        if difference == 0:
            st.success("Minden HST eladás bekerült a ténytáblába vagy az elutasítottak közé.")
        else:
            st.error(f"{difference} HST eladás hiányzik a ténytáblából és az elutasítottak közül is.")

        st.subheader("Elutasítások oka")
        rejected = monitor.rejected_by_reason()
        if rejected:
            st.dataframe(rejected, hide_index=True)
        else:
            st.write("Nincs elutasított eladás.")

        st.subheader("Ismeretlen dimenziókulcsok a fact_sales-ben")
        st.caption("unknown: hiányzó vagy nem létező azonosító; not_applicable: nincs azonosító (nem törzsvásárló, nincs akció).")
        st.dataframe(monitor.unknown_keys(), hide_index=True)

        st.subheader("Ismeretlen attribútumértékek")
        st.caption("Az 'Ismeretlen' értékű sorok száma.")
        st.dataframe(monitor.unknown_attributes(), hide_index=True)
    else:
        st.info("A DWH réteg még nincs betöltve.")

    st.subheader("Az utolsó futás tesztjei")
    tests = monitor.latest_tests()
    if tests:
        failed = [test for test in tests if test["status"] != "pass"]
        st.write(f"`{tests[0]['run_id']}`: {len(tests)} teszt, ebből {len(failed)} nem sikeres.")
        st.dataframe(
            tests,
            column_order=["layer", "step_name", "status", "failures", "message"],
            hide_index=True,
            use_container_width=True,
        )
    else:
        st.write("Nincs naplózott teszteredmény.")


def reset_page():
    st.title("Visszaállítás")
    st.write(
        "Kiüríti a staging táblákat és a landing zone-t, törli a HST és DWH táblákat, "
        "valamint a futásnaplót. A mapping táblák és a nézetek megmaradnak."
    )
    busy = monitor.is_busy()
    if busy:
        st.info("Betöltés vagy visszaállítás fut, a visszaállítás most nem indítható.")
    confirmed = st.checkbox("Tudomásul veszem, hogy a betöltött adatok elvesznek")
    if st.button("Visszaállítás indítása", type="primary", disabled=busy or not confirmed):
        airflow_client.trigger_dag(RESET_DAG_ID)
        st.success("A visszaállítás elindult.")

    st.subheader("Korábbi visszaállítások")
    resets = [monitor.run_row(run) for run in airflow_client.list_dag_runs(RESET_DAG_ID, limit=5)]
    st.dataframe(resets, hide_index=True, use_container_width=True)


st.set_page_config(page_title="Retail DWH monitor", layout="wide")
st.navigation([
    st.Page(load_page, title="Betöltés", default=True),
    st.Page(runs_page, title="Futások"),
    st.Page(layers_page, title="Rétegek"),
    st.Page(quality_page, title="Adatminőség"),
    st.Page(reset_page, title="Visszaállítás"),
]).run()
