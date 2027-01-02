package reprocessing

// Windows cannot attest the Unix owner, links and mount permissions required
// for deployment custody. Do not admit a reprocessing session on this host.
func ReadDeploymentFile(string) ([]byte, error) { return nil, ErrPermit }
