Test certificates and keys for TlsIT and PemKeysTest. They are self-signed
and are for tests only (CN=localhost, valid for 100 years). Do not use them
on a server.

rsa-cert.pem, rsa-key.pem     RSA 2048, key in PKCS#8 (BEGIN PRIVATE KEY)
ec-cert.pem, ec-key.pem       EC P-256, key in PKCS#8
rsa-key-pkcs1.pem             the RSA key in PKCS#1 (BEGIN RSA PRIVATE KEY),
                              the service does not accept this format
