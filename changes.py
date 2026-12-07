    def _should_preserve_date_columns(
        cls,
        source_system: str,
        table_name: str,
        gold_cfg: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        Determines whether DateType columns should be preserved instead of cast to string.
        Resolution precedence: table config > source config > source default ('workday', 'peakon' only).
        Leaves all other sources (servicenow, moveworks, genesys, etc.) strictly untouched.
        """
        clean_src = (source_system or "").strip().lower()
        if GoldConfigLoader and gold_cfg:
            try:
                tbl_cfg = GoldConfigLoader.get_table_config(clean_src, table_name, gold_cfg) or {}
                if "preserve_date_columns" in tbl_cfg:
                    return bool(tbl_cfg["preserve_date_columns"])
                src_cfg = GoldConfigLoader.get_source_config(clean_src, gold_cfg) or {}
                if "preserve_date_columns" in src_cfg:
                    return bool(src_cfg["preserve_date_columns"])
            except Exception:
                pass
        return clean_src in ("workday", "peakon")




                # Convert business/data columns to StringType (preserve DateType when enabled, e.g. workday, peakon)
                preserve_dates = cls._should_preserve_date_columns(source_system, clean_base_name, gold_cfg)
                date_cols = set()
                if preserve_dates:
                    try:
                        for field in df_mart.schema.fields:
                            if field.dataType.simpleString().lower() == "date":
                                date_cols.add(field.name)
                    except Exception:
                        pass

                for col_name in df_mart.columns:
                    if col_name not in ("_updated_at", "_inserted_at", "_data_as_of") and col_name not in date_cols:
                        df_mart = df_mart.withColumn(col_name, col(col_name).cast("string"))
