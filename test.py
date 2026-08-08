import pandas as pd

df = pd.read_csv(
    "data/flights.csv",
    dtype={
        "ORIGIN_AIRPORT": str,
        "DESTINATION_AIRPORT": str
    }
)

print(df.shape)