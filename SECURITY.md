# Security

Since handles sign-in tokens and decides which rows a device may read and write, so reports of security problems are welcome.

## Reporting a problem

Please do not open a public issue for a security problem. Use GitHub's private reporting instead: on this repository open the **Security** tab and choose **Report a vulnerability**. Only the maintainers can read the report.

Say what you found, the version or commit, the database (PostgreSQL, MongoDB or SQL Server), and the smallest steps that show it. You will get an answer in the report's thread.

## What is covered

- The server in this repository.
- The TypeScript client (`since-js`) and the link helper (`carrier-sdk`); report those in their own repositories the same way.

Since is pre-release. Fixes go to `main` and into the next tagged version; older versions are not patched.
