"""Stage the IATI Tables CSV bundle as Parquet (only the tables we use).

Usage: uv run python pipeline/01_stage.py <data_dir>
<data_dir> holds iati_csv.zip; Parquet goes to <data_dir>/pq/.
CSV members are extracted one at a time and deleted, so peak disk is ~10 GB.
"""
import sys, subprocess, pathlib, time
import duckdb

D = pathlib.Path(sys.argv[1]); PQ = D / "pq"; PQ.mkdir(exist_ok=True)
TMP = D / "csv"; TMP.mkdir(exist_ok=True)
con = duckdb.connect(); con.execute(f"set memory_limit='8GB'; set temp_directory='{D}/tmp'")

TABLES = {
    "activity": """dataset,_link,prefix,iatiidentifier,plannedstart,actualstart,plannedend,actualend,
        reportingorg_ref,reportingorg_type,reportingorg_secondaryreporter,reportingorg_narrative,title_narrative,
        activitystatus_code,activityscope_code,collaborationtype_code,defaultflowtype_code,defaultfinancetype_code,
        hierarchy,humanitarian,lastupdateddatetime""",
    "transaction": """_link,_link_activity,prefix,iatiidentifier,reportingorg_ref,ref,transactiontype_code,transactiondate_isodate,
        value_usd,value_currency,description_narrative,providerorg_ref,providerorg_provideractivityid,providerorg_type,
        providerorg_narrative,receiverorg_ref,receiverorg_receiveractivityid,receiverorg_type,receiverorg_narrative,
        recipientcountry_code,sector_code,financetype_code,flowtype_code""",
    "participatingorg": "_link_activity,prefix,iatiidentifier,reportingorg_ref,ref,type,role,activityid,narrative",
    "relatedactivity": "_link_activity,prefix,iatiidentifier,reportingorg_ref,ref,type",
    "recipientcountry": "_link_activity,iatiidentifier,code,codename,percentage",
    "recipientregion": "*",
    "sector": "*",
    "organisation": "*",
    "otheridentifier": "*",
    "description": "*",
    "description_narrative": "*",
    "planneddisbursement": "*",
}
for t, cols in TABLES.items():
    out = PQ / f"{t}.parquet"
    if out.exists(): continue
    t0 = time.time()
    subprocess.run(["unzip", "-o", "-q", "-j", str(D / "iati_csv.zip"), f"iati/{t}.csv", "-d", str(TMP)], check=True)
    f = TMP / f"{t}.csv"
    # quoted newlines make parallel CSV reading unsafe; all_varchar keeps odd values intact
    con.execute(f"""copy (select {cols} from read_csv('{f}', header=true, all_varchar=true, quote='"', escape='"',
        parallel=false, max_line_size=20000000)) to '{out}' (format parquet, compression zstd)""")
    n = con.execute(f"select count(*) from '{out}'").fetchone()[0]
    f.unlink(); print(f"{t:22s} {n:>12,} rows {out.stat().st_size/1e6:8.0f} MB {time.time()-t0:5.0f}s", flush=True)
