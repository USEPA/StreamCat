from pathlib import Path

import pandas as pd

from stream_cat_config import FINAL_DIR, LOCAL_DIR


CONTROL_FILE = Path("ControlTable_StreamCat.csv")
FINAL_DIR = Path(FINAL_DIR)
INPUT_FILE = FINAL_DIR / "Slope.parquet"
EXCLUDE_FILE = Path(LOCAL_DIR) / "GreatLakesExcludeCOMIDs.parquet"


def get_control_row(control, input_file):
    rows = control[
        (control["run"] == 1)
        & (control["FullTableName"] == input_file.stem)
    ]
    if len(rows) != 1:
        raise ValueError(
            f"Expected one active control row for {input_file.stem}, found {len(rows)}"
        )
    return rows.iloc[0]


def build_final_table(input_file, exclude_file, control_file):
    table = pd.read_parquet(input_file)
    control = pd.read_csv(control_file)
    row = get_control_row(control, input_file)

    if row.MetricType != "Mean":
        raise ValueError(
            f"Single-file processing currently supports Mean metrics, not {row.MetricType}"
        )

    append_metric = "" if row.AppendMetric == "none" else row.AppendMetric
    metric_name = row.MetricName
    cat_suffix = f"Cat{append_metric}"
    ws_suffix = f"Ws{append_metric}"

    required_columns = [
        "COMID",
        "CatAreaSqKm",
        "CatPctFull",
        "WsAreaSqKm",
        "WsPctFull",
        f"CatSum{append_metric}",
        f"CatCount{append_metric}",
        f"WsSum{append_metric}",
        f"WsCount{append_metric}",
    ]
    missing_columns = [column for column in required_columns if column not in table]
    if missing_columns:
        raise KeyError(f"Missing required columns: {', '.join(missing_columns)}")

    table[f"{metric_name}{cat_suffix}"] = (
        table[f"CatSum{append_metric}"] / table[f"CatCount{append_metric}"]
    )
    table[f"{metric_name}{ws_suffix}"] = (
        table[f"WsSum{append_metric}"] / table[f"WsCount{append_metric}"]
    )

    final = table[
        [
            "COMID",
            "CatAreaSqKm",
            "WsAreaSqKm",
            "CatPctFull",
            "WsPctFull",
            f"{metric_name}{cat_suffix}",
            f"{metric_name}{ws_suffix}",
        ]
    ].copy()

    if exclude_file.exists():
        excluded_comids = pd.read_parquet(exclude_file, columns=["COMID"])
        final = final[~final["COMID"].isin(excluded_comids["COMID"])]

    return final


def main():
    if not INPUT_FILE.is_file():
        raise FileNotFoundError(f"Input parquet not found: {INPUT_FILE}")

    final = build_final_table(INPUT_FILE, EXCLUDE_FILE, CONTROL_FILE)
    final.to_parquet(INPUT_FILE, index=False)
    print(f"Wrote {len(final):,} rows to {INPUT_FILE}")


if __name__ == "__main__":
    main()
"""
Created on Jan 22, 2016
Process landscape layers through NHDPlusV21 framework with
control CSV using the `run` column to determine processing layers.
Assumes landscape layer in desired projection with appropriate
pre-processing to deal with any reclassing of values or recoding of
NA, and directories of NHDPlusV2 data installed in standard directory
format.

\b
examples:
    * `$ python StreamCat.py -c alt.csv`
    * `$ python StreamCat.py -c rel/path/alt.csv`
    * `$ python StreamCat.py -c /abs/path/alt.csv`
"""

#import math
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from stream_cat_config import(
    LOCAL_DIR,
    FINAL_DIR,
    ACCUM_DIR,
    OUT_DIR
    )

control = "ControlTable_StreamCat.csv"
FINAL_DIR = 'O:/DATA/LAB/COR/Geospatial_Library_Projects/StreamCat/FTP_Staging/FinalTables'

def build_stats(tbl, stats):
    if not stats:
        for c in tbl.columns.tolist():
            stats[c] = {"min": tbl[c].min(), "max": tbl[c].max()}
        return stats
    for col in tbl.columns.tolist():
        if tbl[col].min() < stats[col]["min"]:
            stats[col]["min"] = tbl[col].min()
        if tbl[col].max() > stats[col]["max"]:
            stats[col]["max"] = tbl[col].max()
    return stats



OUT_DIR = Path(OUT_DIR)
FINAL_DIR = Path(FINAL_DIR)


ctl = pd.read_csv(control)
print(ctl.query("run == 1").MetricName.head())
#exit()

inputs = np.load(ACCUM_DIR + "/vpu_inputs.npy", allow_pickle=True).item()

runners = ctl.query("run == 1").groupby("Final_Table_Name")
#for _, row in runners.iterrows():
    #if row.Year is not None:
        #row.FullTableName = row.FullTableName + "_" + str(row.Year)[:-2]
        #row.MetricName = row.MetricName + "_" + str(row.Year)[:-2] 
#runners = runners.groupby("Final_Table_Name")
        
tables = runners["FullTableName"].unique().to_dict()
# check that all accumulated files are present
missing = []
fn = "{}_{}.parquet"
for table, metrics in tables.items():  # make sure all tables exist
    for vpu in inputs:
        print(vpu)
        for metric in metrics:
            print(metric)
            accumulated_file = OUT_DIR / fn.format(metric, vpu)
            if not os.path.exists(accumulated_file):
                missing.append(accumulated_file)

if len(missing) > 0:
    for miss in missing:
        print(f"Missing {miss.name}")
    print("Check output from StreamCat.py")
    sys.exit()

for table, metrics in tables.items():
    print(f"Running {table} .....into {FINAL_DIR}")
    out_file = str(FINAL_DIR) +  '/' +  str(table) + '_' + '.parquet'
    final_file = str(FINAL_DIR) +  '/' +  str(table) + '_' + '.parquet'
    if not Path(out_file).is_file():
        for metric_count, metric in enumerate(metrics):
            print(metric)
            idx = ctl.loc[ctl.FullTableName == metric].index.item()
            row = ctl.iloc[idx].copy()

            a_m = "" if row.AppendMetric == "none" else row.AppendMetric
            # Read in the StreamCat allocation and accumulation table
            files = [f for f in OUT_DIR.iterdir() if '.parquet' in f.name and metric in f.name and 'connectors' not in f.name]
            dfs = [pd.read_parquet(OUT_DIR / file) for file in files]
            tbl = pd.concat(dfs, ignore_index=True)
            
            front_cols = [
                title
                for title in tbl.columns
                for x in ["COMID", "AreaSqKm", "PctFull"]
                if x in title and not "Up" in title
            ]
            _, catArea, catPct, wsArea, wsPct = front_cols
            # re-order for correct sequence
            front_cols = [front_cols[i] for i in [0, 1, 3, 2, 4]]

            # this protects summarization if the field is
            summaries = (
                row.summaryfield.split(";")
                if not str(row.summaryfield) == "nan"
                else None
            )

            weighted_cat_area = tbl[catArea] * (tbl[catPct] / 100)
            weighted_ws_area = tbl[wsArea] * (tbl[wsPct] / 100)
            if row.MetricType == "Mean":
                cat_colname = row.MetricName + "Cat" + a_m
                ws_colname = row.MetricName + "Ws" + a_m
                tbl[cat_colname] = tbl["CatSum%s" % a_m] #/ tbl["CatCount%s" % a_m]
                #) * row.Conversion
                tbl[ws_colname] = tbl["WsSum%s" % a_m] #/ tbl["WsCount%s" % a_m]
                #) * row.Conversion
                if metric_count == 0:
                    final = tbl[front_cols + [cat_colname] + [ws_colname]]
                else:
                    tbl = tbl[["COMID", cat_colname, ws_colname]]
                    final = pd.merge(final, tbl, on="COMID")

            if row.MetricType == "Density":
                cat_colname = row.MetricName + "Cat" + a_m
                ws_colname = row.MetricName + "Ws" + a_m
                if summaries:
                    cat_sums = []
                    ws_sums = []
                    for summary in summaries:
                        if "Dens" in row.MetricName:
                            row.MetricName = row.MetricName[:-4]
                        sum_col_cat = (
                            row.MetricName + summary + "Cat" + a_m
                        ).replace("M3", "")
                        sum_col_ws = (
                            row.MetricName + summary + "Ws" + a_m
                        ).replace("M3", "")
                        tbl[sum_col_cat] = tbl["Cat" + summary] / weighted_cat_area
                        tbl[sum_col_ws] = tbl["Ws" + summary] / weighted_ws_area
                        cat_sums = pd.concat([cat_sums,sum_col_cat], axis=0, ignore_index=False)
                        ws_sums = pd.concat([ws_sums,sum_col_ws], axis=0, ignore_index=False)
                if table in ["RoadStreamCrossings", "CanalDensity"]:
                    tbl[cat_colname] = (
                        tbl.CatSum / weighted_cat_area * row.Conversion
                    )
                    tbl[ws_colname] = tbl.WsSum / weighted_ws_area * row.Conversion
                else:
                    tbl[cat_colname] = (
                        tbl["CatCount%s" % a_m] #/ weighted_cat_area * row.Conversion
                    )
                    tbl[ws_colname] = (
                        tbl["WsCount%s" % a_m] #/ weighted_ws_area * row.Conversion
                    )
                if summaries:
                    end_cols = (
                        [cat_colname]
                        + [x.strip("M3") for x in cat_sums]
                        + [ws_colname]
                        + [x.strip("M3") for x in ws_sums]
                    )
                else:
                    end_cols = [cat_colname, ws_colname]
                if metric_count == 0:
                    final = tbl[front_cols + end_cols].copy()
                else:
                    tbl = tbl[["COMID"] + end_cols]
                    final = pd.merge(final, tbl, on="COMID")

            if row.MetricType == "Percent":
                lookup = pd.read_csv(row.MetricName)
                cat_named = [
                    "Pct{}Cat{}".format(x, a_m) for x in lookup.final_val.values
                ]
                ws_named = [
                    "Pct{}Ws{}".format(x, a_m) for x in lookup.final_val.values
                ]
                catcols, wscols = [], []
                for col in tbl.columns:
                    print(col)
                    if "CatVALUE" in col and not "Up" in col:
                        tbl[col] = (tbl[col] * 1e-6) / weighted_cat_area * 100
                        # catcols = pd.concat([pd.Series(catcols),pd.Series(col)], axis=0, ignore_index=False)
                        catcols = catcols + [col]
                    if "WsVALUE" in col:
                        tbl[col] = (tbl[col] * 1e-6) / weighted_ws_area * 100
                        # wscols = pd.concat([pd.Series(wscols),pd.Series(col)], axis=0, ignore_index=False)
                        wscols = wscols + [col]
                if metric_count == 0:
                    final = tbl[front_cols + catcols + wscols]
                    final.columns = front_cols + cat_named + ws_named
                else:
                    final2 = tbl[["COMID"] + catcols + wscols]
                    final2.columns = ["COMID"] + cat_named + ws_named
                    final = pd.merge(final, final2, on="COMID")

        #final['COMID'] = final.index
        #final = final.set_index("COMID")
        final_table = pa.Table.from_pandas(final)
        # Final screen to ensure we don't have extra Great Lake catchments included
        # in order to match standard COMIDs delivered in StreamCat products
        exludes = pd.read_parquet(LOCAL_DIR + "/GreatLakesExcludeCOMIDs.parquet")
        final_table = final_table.filter(
            ~final_table.column("COMID").isin(exludes["COMID"].to_list())
        )
        pq.write_table(final_table, final_file)
