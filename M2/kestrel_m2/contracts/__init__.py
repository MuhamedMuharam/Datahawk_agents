"""The contracts: checks on every record and every table (batch pipeline; Kafka in Task 4).

records.py     Pydantic: one model per record type, checked at the door (step 2)
tables.py      Pandera: one schema per silver table, checked between zones (step 4)
quarantine.py  the 11 reasons, halting, the 5% rule, writing quarantine files
"""
