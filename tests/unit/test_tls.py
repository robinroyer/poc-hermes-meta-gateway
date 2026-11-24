from mhg.tls import ensure_tls, server_ssl_context


def test_ensure_tls_is_idempotent_and_bundles_the_ca(tmp_path):
    files = ensure_tls(tmp_path)
    first = files.server_cert.read_bytes()
    assert ensure_tls(tmp_path).server_cert.read_bytes() == first
    assert server_ssl_context(files)
    assert files.ca_cert.read_text() in files.ca_bundle.read_text()
