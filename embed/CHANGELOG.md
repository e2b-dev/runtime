# Changelog

## 0.32.0 (2026-12-09)


### Features

* **featureflags:** make Firecracker v1.17-0.5.0 the default for new template builds (8193874)


### Bug Fixes

* **embed:** override tar to 8.0.4 and minimatch to 11.0.10 (1aa5f85)

## 0.31.0 (2026-12-03)


### Bug Fixes

* **api:** skip full hugepage pools without spending a placement attempt (9e1a9e2)
* **deps:** update ts patch updates (36b81fa)


### Miscellaneous Chores

* **deps:** update misc patch updates (dc4b758)
* **deps:** update misc patch updates (bafbc0f)
* **deps:** update otel/opentelemetry-collector-contrib docker tag to v0.166.0 (56d18cb)
* **deps:** update postgres docker tag to v18.7 (6e0739a)
* **deps:** update timberio/vector docker tag to v0.62.0 (e666946)

## 0.30.0 (2026-11-06)


### Features

* **clean-nfs-cache:** run budget and multi-sample runs (9fd10b7)
* **embed:** run the dashboard on the api alone, without dashboard-api (9d9370a)
* **featureflags:** make the Firecracker v1.17 line the default for new template builds (09f5c85)


### Bug Fixes

* **deps:** move the workspace to the Go 1.27.3 toolchain (839f8d7)
* **embed:** start ClickHouse without the image's temporary init server (7a44804)
* **orchestrator:** the volume mount test passes the envd version its request takes (5a1c076)


### Code Refactoring

* **dashboard-api:** remove the cluster routes now served by the API (d1ab3fa)
