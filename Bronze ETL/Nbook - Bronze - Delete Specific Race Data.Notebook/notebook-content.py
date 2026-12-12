# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "cbf6d77c-d47c-4d87-97c6-3980282da182",
# META       "default_lakehouse_name": "Lake_F1_Bronze",
# META       "default_lakehouse_workspace_id": "265d92f7-0795-4b79-b272-0e06281c49c5",
# META       "known_lakehouses": [
# META         {
# META           "id": "cbf6d77c-d47c-4d87-97c6-3980282da182"
# META         },
# META         {
# META           "id": "895b8adc-96b6-4c1a-ae38-eba7a2566e4e"
# META         },
# META         {
# META           "id": "0fb46a7a-f73d-4af7-ae4e-ec2a0a2daead"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

Race_Id = 1292
Race_Id = int(Race_Id)  # evita inyección o errores por texto

tables_to_delete = [
    ("Lake_F1_Bronze.dbo.Old_Qualifying", "race_id"),
    ("Lake_F1_Bronze.dbo.Pit_stop", "race_id"),
    ("Lake_F1_Bronze.dbo.Practice_1", "race_id"),
    ("Lake_F1_Bronze.dbo.Practice_2", "race_id"),
    ("Lake_F1_Bronze.dbo.Practice_3", "race_id"),
    ("Lake_F1_Bronze.dbo.Qualifying", "race_id"),
    ("Lake_F1_Bronze.dbo.Races_Results", "race_id"),
    ("Lake_F1_Bronze.dbo.Sprint_Qualifying", "race_id"),
    ("Lake_F1_Bronze.dbo.Sprint_Race_Results", "race_id"),
    ("Lake_F1_Bronze.dbo.Sprint_Starting_Grid", "race_id"),
    ("Lake_F1_Bronze.dbo.Starting_Grid", "race_id"),
    ("Lake_F1_Bronze.dbo.Fast_Laps", "race_id"),
    ("Lake_F1_Bronze.dbo.All_Races", "race_id"),

    ("Lake_F1_Gold.dbo.Pit_Stops", "Race_Id"),
    ("Lake_F1_Gold.dbo.Practices", "Race_Id"),
    ("Lake_F1_Gold.dbo.Qualifying", "Race_Id"),
    ("Lake_F1_Gold.dbo.Races_Results", "Race_Id"),
    ("Lake_F1_Gold.dbo.Sprint_Qualifying", "Race_Id"),
    ("Lake_F1_Gold.dbo.Sprint_Starting_Grid", "Race_Id"),
    ("Lake_F1_Gold.dbo.Starting_Grid", "Race_Id"),
    ("Lake_F1_Gold.dbo.Sprint_Races_Result", "Race_Id"),
    ("Lake_F1_Gold.dbo.Dim_Races", "Race_Id"),
]

for table_name, column_name in tables_to_delete:
    count_df = spark.sql(f"""
        SELECT COUNT(*) AS rows_to_delete
        FROM {table_name}
        WHERE {column_name} = {Race_Id}
    """)
    
    rows_to_delete = count_df.collect()[0]["rows_to_delete"]
    print(f"{table_name}: {rows_to_delete} rows")

    if rows_to_delete > 0:
        spark.sql(f"""
            DELETE FROM {table_name}
            WHERE {column_name} = {Race_Id}
        """)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
