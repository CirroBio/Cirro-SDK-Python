

def handle(update):
    print(f"{update.item_type.value} {update.item_id} {update.change_type.value}")

with cirro.events.subscribe(project_id, handle):
    cirro.execution.run_analysis(...)
