# Bitwarden Secrets Manager

Read the secrets of a Bitwarden Secrets Manager machine account with the `bws` CLI, without approval prompts on headless or [remote](./remote-access.md) servers. For items in a normal vault, see [Bitwarden vault](./secrets-bitwarden.md). See [Secrets](./secrets.md) for basics.

## Set it up

1. In Secrets Manager, create a [machine account](https://bitwarden.com/help/machine-accounts/) that can read **only** the projects T3 Code needs, and create an access token for it. Copy the one-time token.
2. Install the [Secrets Manager CLI](https://bitwarden.com/help/secrets-manager-cli/) (`bws`) on the T3 Code server machine.
3. In **Settings → Secrets → Add provider**, pick **Bitwarden Secrets Manager** and enter a name and the token. Set **Server URL** for EU accounts (`https://vault.bitwarden.eu`) and self-hosted servers.

The provider shows **Ready** once Bitwarden accepts the token, or what is missing.

To keep the token out of T3 Code's settings, leave it empty and set `BWS_ACCESS_TOKEN` in the server's environment (for a background service, add it to [`service.env`](./background-service.md#configure-the-service-environment) and run `t3 service restart`). It then goes to **Server URL**, or, without one, to the server `bws` is set up for.

## References

| Reference                       | Reads                                                |
| ------------------------------- | ---------------------------------------------------- |
| `bws://Web App/API_KEY`         | The secret with that name in that project.           |
| `bws://be8e0ad8-…-b02f014d4158` | The secret with that ID, also one without a project. |

## Notes

- **Agent scope**: agents run as the server's user, so they can read anything the machine account can. A token in the server's environment is also inherited by every agent.
- **Names**: T3 Code never picks between two projects or secrets with the same name. Use the ID for those: `bws secret list | jq '.[] | {id, key}'`.
- **Audit log**: Bitwarden records each secret T3 Code asks for. References by project read the whole project; a single reference by ID reads one secret.
- T3 Code times out secret reads after 45 seconds.
