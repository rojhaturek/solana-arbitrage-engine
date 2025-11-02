## Security Notes

- Private keys are read from the path defined by `KEYPAIR_PATH`; never log or commit them.
- Administrative endpoints are protected by the `ADMIN_TOKEN` header—rotate it frequently.
- Use a proper secret manager in production rather than distributing `.env` files.
- External calls apply rate limiting, 5s timeouts, retries, and jitter; review and tune these limits for your infrastructure.

