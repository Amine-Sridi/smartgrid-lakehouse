import subprocess
from pathlib import Path

MR = Path(__file__).resolve().parents[1] / "mapreduce"


def test_streaming_job_logic():
    head = "meter_id,building_id,event_time,consumption_kwh,voltage_v,current_a,power_factor\n"
    split1 = head + "M1,B1,2026-01-01T00:00:00,1.5,230,1,0.9\nM1,B1,2026-01-01T00:15:00,,230,1,0.9\n"
    split2 = head + "M2,B1,2026-01-02T00:00:00,2.5,230,1,0.9\nM2,B2,1970-01-01 ??,1.0,230,1,0.9\nM2,B1,2026-02-01T00:00:00,-1,230,1,0.9\n"
    run = lambda script, text: subprocess.run(["awk", "-f", str(MR / script)], input=text, capture_output=True, text=True, check=True).stdout
    shuffled = "".join(sorted((run("mapper.awk", split1) + run("mapper.awk", split2)).splitlines(True)))
    assert run("reducer.awk", shuffled).splitlines() == ["2026-01\tB1\t3\t2\t4.0000", "2026-02\tB1\t1\t0\t0.0000", "illisible\tB2\t1\t1\t1.0000"]
