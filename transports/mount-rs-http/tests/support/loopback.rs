/// The test servers speak plain HTTP on loopback. Avoid loading the system
/// trust store or routing these requests through a configured proxy.
pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .tls_built_in_root_certs(false)
        .no_proxy()
        .build()
        .expect("build loopback HTTP client")
}
