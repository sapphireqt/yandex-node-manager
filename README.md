## Preemptible Node Killer (aka Node Manager)

A small utility that proactively terminates preemptible machines before they are interrupted by the provider.

### Why
- In Yandex Cloud, nodes reboot every 22–24 hours, and workloads have no way to be notified or prepare for this. 
- After a reboot, it is effectively the same machine rather than a clean one started from scratch; artifacts from the previous run may remain on disk and affect future runs.
