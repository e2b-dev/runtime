# Changelog

## 0.32.0 (2026-12-09)


### Bug Fixes

* **deps:** update module github.com/launchdarkly/go-server-sdk/v7 to v7.23.1 (040aa84)
* **orchestrator,api:** report a guest power-off during the envd probe as its own refusal (f9a7465)


### Performance Improvements

* **api:** report a sandbox run as one analytics event behind a flag (6d4a351)

## 0.31.0 (2026-12-03)


### Features

* **api:** let a sandbox turn off localhost port forwarding on create (2c528a9)
* **api:** return CPU and memory resize limits on build and sandbox reads (3f0822f)
* **scheduling-api:** add cluster nodes synced from discovery (ccc07da)
* **scheduling-api:** add cluster provider and remote cluster discovery (33ba18b)
* **scheduling-api:** add feature flag client (a2bb09b)
* **scheduling-api:** add instance state for discovered nodes (72f5d1e)
* **scheduling-api:** add node client for discovery (741e750)
* **scheduling-api:** add node lookup and status control (81767c8)
* **scheduling-api:** add opt-in node discovery (5a8afe4)
* **scheduling-api:** register node service with readiness checks (d3fdd96)
* **scheduling-api:** support nomad service discovery (385c568)


### Bug Fixes

* **deps:** update go-redis to v9.24.0 (5c9d15a)
* **deps:** update Kubernetes Go modules to v0.37.3 and unblock CI (8d28ddf)
* **deps:** update module github.com/grafana/loki/v3 to v3.7.10 (61aa1d6)
* **deps:** update module github.com/launchdarkly/go-sdk-common/v3 to v3.6.0 (8a9edbb)
* **deps:** update module github.com/launchdarkly/go-server-sdk/v7 to v7.23.0 (5c28b7d)
* **scheduling-api:** preserve connections during refresh and shutdown (9496a29)


### Code Refactoring

* **scheduling-api:** share cluster discovery (3051ac5)
* **shared:** centralize remote cluster connections (ac89ecd)


### Miscellaneous Chores

* **deps:** update module github.com/go-swagger/go-swagger to v0.36.8 (a0fd9d7)
