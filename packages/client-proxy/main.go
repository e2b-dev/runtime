package main

import "github.com/e2b-dev/infra/packages/proxy/pkg/proxyserver"

var (
	commitSHA string
	version   = "0.32.0" // x-release-please-version
)

func main() {
	proxyserver.Run(proxyserver.Options{
		Version:   version,
		CommitSHA: commitSHA,
	})
}
