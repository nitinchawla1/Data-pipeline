                # Resolve Merge Strategy from config/CLI ('upsert' vs 'overwrite')
                tbl_cfg = GoldConfigLoader.get_table_config(source_system, clean_base_name, gold_cfg) if (GoldConfigLoader and gold_cfg) else {}
                src_cfg = GoldConfigLoader.get_source_config(source_system, gold_cfg) if (GoldConfigLoader and gold_cfg) else {}
                merge_strategy = str(
                    tbl_cfg.get("merge_strategy")
                    or src_cfg.get("merge_strategy")
                    or (params or {}).get("MERGE_STRATEGY")
                    or ((params or {}).get("ARG_DICT") or {}).get("MERGE_STRATEGY")
                    or "upsert"
                ).strip().lower()
