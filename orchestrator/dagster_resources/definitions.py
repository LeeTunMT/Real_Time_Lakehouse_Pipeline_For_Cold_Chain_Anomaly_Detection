from dagster import Definitions, ScheduleDefinition, load_assets_from_modules
from dagster_resources import assets

# Load all assets from file assets.py
all_assets = load_assets_from_modules([assets])

# # Cron "0 * * * *" mean that the schedule will run at the start of every hour (e.g., 1:00, 2:00, 3:00, etc.).
# hourly_schedule = ScheduleDefinition(
#     job_name="lakehouse_update_job",
#     cron_schedule="0 * * * *",
#     target=all_assets,
# )

# defs = Definitions(
#     assets=all_assets,
#     schedules=[hourly_schedule],
# )

# create schedule run every 45 minutes 
quarter_hour_schedule = ScheduleDefinition(
    name="quarter_hour_schedule", 
    cron_schedule="*/45 * * * *",
    target=all_assets,  # Duy nhất 1
)

defs = Definitions(
    assets=all_assets,
    schedules=[quarter_hour_schedule],
)