# Databricks notebook source
dbutils.widgets.text("run_full_validation", "")
if dbutils.widgets.get("run_full_validation") != "false":
    raise ValueError("run_full_validation must be exactly true or false")
print("Full validation explicitly skipped")
