# Bitwarden vault

Read items from a Bitwarden vault (bitwarden.com, bitwarden.eu, or self-hosted, including Vaultwarden) with the `bw` CLI. On a server nobody sits at, [Bitwarden Secrets Manager](./secrets-bitwarden-secrets-manager.md) reaches less and needs no master password. See [Secrets](./secrets.md) for basics.

> **Agent scope**: agents run as the server's user, so they can open **everything** in this vault, not only the items you reference. That goes for a saved master password (kept with the API key in files only that user can read, until you remove the provider), for `BW_SESSION`, and for an unlock with the desktop app. Use an account that holds only what agents may see.

## Set it up

1. Install the [Bitwarden CLI](https://bitwarden.com/help/cli/) (`bw`) on the T3 Code server machine.
2. In the Bitwarden web app, open **Settings → Security → Keys**, select **View API key** and copy `client_id` and `client_secret`.
3. In **Settings → Secrets → Add provider**, pick **Bitwarden** and enter a name, the API key and your master password. Set **Server URL** for EU accounts (`https://vault.bitwarden.eu`) and self-hosted servers.

The provider shows **Ready** once its vault opens, or what is missing. T3 Code signs in separately from your own `bw`, so your terminal sessions keep working. After you rotate the API key or change the master password at Bitwarden, enter the new one here too.

## Unlock without saving the master password

Leave **Master password** empty, then use one of these:

- **Desktop app**: with Bitwarden's desktop app (2026.9 or newer) running on the server machine and biometric unlock on, T3 Code asks it to unlock the same account. Select **Check again** next to the provider to be asked again. An approval ends once T3 Code has not used the vault for 10 minutes.
- **Your own `bw`**: leave the API key and **Server URL** empty too. T3 Code then uses the account you signed in to with `bw login` on that machine and `BW_SESSION` from the server's environment (for a background service, [`service.env`](./background-service.md#configure-the-service-environment)). If that session has ended, T3 Code unlocks the vault itself, which ends other sessions of the same `bw`.

## References

Write `bw://item/field`, with the exact name or ID of the item.

| Reference                      | Reads                                                                  |
| ------------------------------ | ---------------------------------------------------------------------- |
| `bw://OpenAI/password`         | The password of a login. Also `username` and `uri`.                    |
| `bw://OpenAI/totp`             | The current code of a login. On bitwarden.com it needs a Premium plan. |
| `bw://OpenAI/api key`          | A custom field.                                                        |
| `bw://OpenAI/fields/password`  | A custom field named like a built-in one.                              |
| `bw://Deploy/notes`            | The notes of any item.                                                 |
| `bw://Server/privateKey`       | A field of an SSH key, card or identity.                               |
| `bw://99ee88d2-…-464b1412/uri` | A field of the item with that ID.                                      |

## Notes

- **Offline**: while Bitwarden cannot be reached, T3 Code reads the vault as of its last sync, and the provider says so.
- **Names**: T3 Code never picks between two items or fields with the same name. Use the item's ID for those, and for names with a slash: `bw list items --search OpenAI | jq '.[] | {id, name}'`.
- **Private certificates**: set `NODE_EXTRA_CA_CERTS` in the server's environment.
- T3 Code times out secret reads after 45 seconds.
