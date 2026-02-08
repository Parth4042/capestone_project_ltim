def write_parquet(df, path, mode="overwrite"):
    (
        df.write
        .mode(mode)
        .option("header", True)
        .parquet(path)
    )
