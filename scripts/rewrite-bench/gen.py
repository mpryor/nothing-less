"""Write the file the speed tests use: gen.py ROWS > file.csv

The same rows as `src/perf_tests.rs` builds: eight columns, about 83 bytes
a line, values spread by a multiplicative hash of the row number.
"""
import sys

STATUS = ["active", "idle", "error", "closed"]


def row(i: int) -> str:
    h = ((i + 1) * 0x9E3779B97F4A7C15 % 2**64) >> 20
    return (
        f"{i},name{h % 1000000:06},dept{h % 20:02},city{h // 20 % 200:03},"
        f"{h % 99991}.{h % 100:02},20{h % 30:02}-{h % 12 + 1:02}-{h % 28 + 1:02},"
        f"{STATUS[h // 7 % 4]},some text {h}"
    )


def main() -> None:
    rows = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
    out = sys.stdout
    out.write("id,name,dept,city,amount,date,status,note\n")
    for i in range(rows):
        out.write(row(i))
        out.write("\n")


if __name__ == "__main__":
    main()
