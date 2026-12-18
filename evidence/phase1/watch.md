# Watcher run 2: inotify (file-event notifications)

5-minute cohort_1 run into a scratch folder (/tmp/watchtest inside the Spark container) so the main landing data was not touched. inotify reports how each file appeared: by rename from a .partial temp file (complete when visible) or created directly under its final name (visible while still being written).

```
watching /tmp/watchtest for 330s with inotify...
# Watch report (inotify)

- events_*.csv files that appeared: 100
- appeared by rename from a .partial file (safe, complete when visible): 99
- CREATED directly under the final name (visible while being written): 1 (1.0%)
    events_000196_20261218T133734.csv
- .partial temp files created: 100
```
