# Watcher run 1: polling every 50 ms (superseded)

Run during the 20-minute cohort_1 run. Polling only saw 8 of the .partial temp files and caught no half-written files: writes finish faster than the poll interval, so this method cannot detect the problem. Replaced by the inotify watcher (see watch.md).

```
watching /opt/kloudkart/landing for 1260s (poll every 50 ms)...
# Watch report

- new events_*.csv files seen: 400
- .partial temp files seen (atomic write in progress): 8
- files that CHANGED SIZE after appearing under their final name: 0
- files that were empty when first seen: 0
```
