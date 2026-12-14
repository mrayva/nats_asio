// Throwaway, self-signed test certificates (EC P-256, valid until 2126), generated only for
// nats_asio's tests - never trusted anywhere else. Shared by the in-process fake-server TLS tests
// and the real-nats-server topology tests.
#pragma once

namespace nats_asio_test_certs {

// CN=localhost, SAN DNS:localhost, IP:127.0.0.1
inline constexpr const char* kGoodCert = R"(-----BEGIN CERTIFICATE-----
MIIBmzCCAUGgAwIBAgIUFDg5Ww9vqjOKv3/TfFGnGMccZ24wCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIxNDAwNTA1NVoYDzIxMjYxMTIw
MDA1MDU1WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAARcRHQ82Eqqvcl3uiMP6xoDUPO1swMl0HIk0sPdz4oKhYtJINaSXoI9
/vWv7s9DkW9lGLGlL2hyR5CYlDP4Wqrco28wbTAdBgNVHQ4EFgQUS3VskipiAZbU
X32aM2YE5J5mVOswHwYDVR0jBBgwFoAUS3VskipiAZbUX32aM2YE5J5mVOswDwYD
VR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEwCgYIKoZI
zj0EAwIDSAAwRQIhAIwIicTitFAEUYewCvhmVQt4kM2PKQzj99Nu7Oi05M6OAiBF
DiUN3IiqEOi8p6yOlnQTBJzDu0QMS4BvYzJJrSm7iw==
-----END CERTIFICATE-----
)";
inline constexpr const char* kGoodKey = R"(-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgn3aCdH8aEmSE8ATO
cRQ7P6Zop9pEvYIMUGB2o17CJL2hRANCAARcRHQ82Eqqvcl3uiMP6xoDUPO1swMl
0HIk0sPdz4oKhYtJINaSXoI9/vWv7s9DkW9lGLGlL2hyR5CYlDP4Wqrc
-----END PRIVATE KEY-----
)";
// CN=wrong.example, SAN DNS:wrong.example only
inline constexpr const char* kWrongCert = R"(-----BEGIN CERTIFICATE-----
MIIBoDCCAUegAwIBAgIUevCnPwzzTRZ3Cv/+Yo7UZZM3IlwwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNd3JvbmcuZXhhbXBsZTAgFw0yNjEyMTQwMDUwNTVaGA8yMTI2
MTEyMDAwNTA1NVowGDEWMBQGA1UEAwwNd3JvbmcuZXhhbXBsZTBZMBMGByqGSM49
AgEGCCqGSM49AwEHA0IABJDvRCDELuT+UsCTSVrKkt7qAsh6uYIK7q/pIVgjyy5f
vn+7T1bygm+HH3DkWVf2fyifw8PqW29QHaaso9zN+n2jbTBrMB0GA1UdDgQWBBSJ
6NbD6SS0TRKyB0k4SqErCwT10TAfBgNVHSMEGDAWgBSJ6NbD6SS0TRKyB0k4SqEr
CwT10TAPBgNVHRMBAf8EBTADAQH/MBgGA1UdEQQRMA+CDXdyb25nLmV4YW1wbGUw
CgYIKoZIzj0EAwIDRwAwRAIgVj9opz10C5yTUZZj6zAc5SukrGfa7bjXUXbyApyA
jlYCICu3T2v1oTrTl8JE7s+QGAjGZoKz5pn2A+y8zaHWIubT
-----END CERTIFICATE-----
)";
inline constexpr const char* kWrongKey = R"(-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQguJNOvWlKefE7aBma
CineSg0oh9d4iJeS+QqBJBF6AzuhRANCAASQ70QgxC7k/lLAk0laypLe6gLIermC
Cu6v6SFYI8suX75/u09W8oJvhx9w5FlX9n8on8PD6ltvUB2mrKPczfp9
-----END PRIVATE KEY-----
)";

} // namespace nats_asio_test_certs
