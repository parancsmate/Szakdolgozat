RETAIL DWH – ETL ÉS FELÜGYELET
==============================

Kiskereskedelmi adattárház szállítmányonkénti betöltéssel.
A forrásfájlok a staging rétegen és a történetet őrző HST rétegen át jutnak el a DWH csillagsémáig.
A folyamatot Apache Airflow vezérli, az átalakításokat a dbt végzi, a betöltést egy Streamlit felületről lehet indítani és követni.


ELŐFELTÉTELEK
-------------

- Docker Desktop (vagy Docker Engine Compose v2-vel), futó állapotban
- Python 3.11 vagy újabb, csak a forrásadatok generálásához
- Szabad portok: 5432, 8080, 8501


1. FORRÁSADATOK GENERÁLÁSA
--------------------------

A generált adatok (Source_Generator/data/) nincsenek a repóban, ezért az első indítás előtt elő kell állítani őket.

    cd Source_Generator
    pip install pandas numpy faker magyar
    python generate_data.py

Tesztelt verziók: Python 3.11.9, pandas 3.0.5, numpy 2.4.6, Faker 40.38.0, magyar 4.2.0.

A szkript létrehozza a batch_1 és batch_2 szállítmányokat a data mappában.
A batch_1 2026-01-01 dátumú, 6 CSV-fájl, szándékos adathibákkal
A batch_2 2027-01-01 dátumú, a második szállítmány, megváltozott törzsadatokkal

A generálás paraméterei (rekordszámok, hibaarány, seed) a Source_Generator/generator_config.py fájlban állíthatók.


2. INDÍTÁS
----------

A projekt gyökérmappájából:

    docker compose up -d --build

Az első indítás néhány percig tart: az Airflow-konténerek induláskor telepítik a dbt-t, az airflow-init pedig létrehozza az Airflow metaadat-adatbázisát. Az állapot ellenőrzése:

    docker compose ps

Az airflow-init konténer a migráció után leáll (Exited (0)), ez a várt működés. A többi konténernek running állapotúnak kell lennie.


3. FELÜLETEK ÉS HOZZÁFÉRÉSEK
----------------------------

Webes felület (monitor)
    Cím:     http://localhost:8501
    Belépés: nincs

Airflow
    Cím:     http://localhost:8080
    Belépés: admin / admin

PostgreSQL
    Cím:     localhost:5432, adatbázis: retail_dwh
    Belépés: postgres / postgres (írás), web_reader / web_reader (csak olvasás)

A jelszavak csak a helyi demókörnyezethez valók.


4. EGY BETÖLTÉS LÉPÉSEI
-----------------------

1. Nyissa meg a webes felületet: http://localhost:8501.
2. A Betöltés oldalon a batch_1 mellett nyomja meg a Szállítás gombot. Ez a szállítmány fájljait a data/incoming mappába (landing zone) másolja.
3. Nyomja meg a Betöltés indítása gombot. A full_etl DAG lefuttatja a staging, a HST és a DWH lépéseit. Az oldal 5 másodpercenként frissül.
4. A sikeres futás után ugyanígy szállítsa le és töltse be a batch_2-t.

A szállítmányokat időrendben kell betölteni. Ha a batch_2 után a batch_1 következne, a HST kaputesztje (assert_snapshot_date_not_decreasing) leállítja a betöltést.


5. VISSZAÁLLÍTÁS ÉS LEÁLLÍTÁS
-----------------------------

A betöltött adatok a Visszaállítás oldalról törölhetők. Ez a reset_demo DAG-ot indítja: kiüríti a staging táblákat és a landing zone-t, törli a HST és DWH táblákat, valamint a futásnaplót.

    docker compose down

Leállítja a konténereket, az adatbázis tartalma megmarad (postgres_data kötet).

    docker compose down -v

Az adatbázis kötetét is törli. A következő indításkor a database/init.sql újra lefut, és üres adatbázis jön létre.


6. TESZTEK
----------

A tesztek a futó rendszeren, konténerben futnak, a monitor szolgáltatás image-ével és hálózatán, ezért a hostra nem kell semmit telepíteni. A környezetnek előtte el kell indulnia (docker compose up -d --build).

A projekt gyökérmappájából, PowerShellben:

    .\tests\run_tests.ps1

Egyes tesztfájlok a -Pattern kapcsolóval futtathatók:

    .\tests\run_tests.ps1 -Pattern "test_1*.py"

Tesztfájlok:

    test_1_functional.py   visszaállítás, batch_1 és batch_2 betöltése, a batch_2 ismételt betöltése
    test_2_data_checks.py  az eladások egyeztetése, időpontra pontos dimenzióverziók, árak
    test_3_error_inputs.py hat szándékosan hibás bemenet, amelyet a rendszernek meg kell állítania
    test_4_ui.py           a webes felület öt oldala és a gombok letiltása futó betöltés közben

A fájlok sorrendben futnak, és a 2–4. fájl az 1. fájl által betöltött állapotra épül. Az első teszt visszaállítja a rendszert, ezért minden betöltött adat törlődik. Egy teljes futás körülbelül 15–20 perc.

Ha a PowerShell nem engedi a szkript futtatását, egyszeri futtatáshoz:

    powershell -ExecutionPolicy Bypass -File .\tests\run_tests.ps1


PROJEKTSZERKEZET
----------------

    Source_Generator/   forrásadat-generátor és a generált szállítmányok (data/)
    database/init.sql   sémák, staging és control táblák, web_reader szerepkör
    airflow/dags/       full_etl, staging_<tábla>, dbt_hst, dbt_dwh, reset_demo
    airflow/src/        staging betöltő, naplózás, visszaállítás
    dbt/                HST és DWH modellek, snapshotok, seedek, tesztek, makrók
    web/                Streamlit felület (monitor konténer)
    tests/              funkcionális, adatellenőrző, hibás bemenetes és felülettesztek
    docker-compose.yaml a teljes környezet
