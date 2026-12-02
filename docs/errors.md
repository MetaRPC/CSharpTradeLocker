# Errors

Every call the service refuses throws `ApiException`. `Code` is a stable reason. A call you cancel throws `OperationCanceledException`; a trade you cancel throws `TradeOutcomeUnknownException`, because it may already have run. See [Stopping](trading.md#stopping). A time limit of zero, a negative or an infinite one is refused.

## Key and money

| Code | Meaning |
| :-- | :-- |
| `API_KEY_INVALID` | the key is wrong |
| `API_KEY_REQUIRED` | this server needs a key |
| `API_KEY_READ_ONLY` | this key may not sign in, connect, disconnect or trade |
| `CONTRACTOR_NOT_FOUND` | the owner of this key no longer exists |
| `INSUFFICIENT_FUNDS` | top up your MetaRPC balance. Until then only Disconnect works |
| `CUSTOMER_KEYS_NOT_CONFIGURED`, `AUTHORITY_UNAVAILABLE`, `AUTHORITY_BUSY` | the service cannot check keys right now: try again |
| `BILLING_ID_INVALID` | contact support |

## Sign-in and connection

| Code | Meaning |
| :-- | :-- |
| `GRANT_NOT_FOUND` | sign in again, or the account is not part of this sign-in |
| `GRANT_LIMIT_REACHED` | too many sign-ins are alive |
| `REAUTHENTICATION_REQUIRED`, `HTTP_401`, `HTTP_403` | the broker sign-in ended: sign in again |
| `TERMINAL_INSTANCE_NOT_FOUND` | the connection is closed, expired or not yours: connect again |
| `SESSION_LIMIT_REACHED` | too many connections are open: disconnect some. They are billed |
| `CONNECTION_ID_IN_USE` | your id already belongs to a connection of another account |
| `CONNECTION_ID_INVALID` | your id is not a GUID |
| `CONNECTION_REUSED` | this call, stream or helper started on a connection whose id belongs, or may belong, to another account now: nothing was sent, connect again |
| `CONNECTION_CHANGING` | a Connect is moving this id to another account right now: try again |
| `CONNECT_ANSWER_INVALID` | the answer has no connection id: call Connect again for the same account |
| `RECONNECT_UNSUPPORTED` | this server cannot repair the broker link |

## Trial

| Code | Meaning |
| :-- | :-- |
| `TRIAL_EXPIRED` | the trial of this sign-in is over |
| `TRIAL_ACCOUNT_LIMIT` | this broker account used its trial starts for today |
| `TRIAL_RATE_LIMITED`, `TRIAL_CAPACITY_REACHED` | too many trials at the moment: try later or use a key |

## Trading and data

| Code | Meaning |
| :-- | :-- |
| `TRADE_OUTCOME_UNKNOWN` | a trade lost its answer, see [Trading](trading.md) |
| `CANCELLED_BEFORE_SENDING` | you cancelled before the trade was sent: nothing was traded |
| `AMBIGUOUS_REQUEST_ID` | this request id was used on several connections: pass the connection id |
| `SYMBOL_NOT_FOUND`, `SYMBOL_AMBIGUOUS` | no symbol, or several, have this name: nothing was sent |
| `POSITION_NOT_FOUND`, `POSITION_SIZE_UNKNOWN` | there is nothing to close, or its size is not known: nothing was sent |
| `GRANT_IS_READ_ONLY` | this broker sign-in may not trade |
| `REQUIRED_MARGIN_UNSUPPORTED` | the broker does not give this value |
| `RATE_LIMITED` | the broker wants fewer calls: wait a little |
| `PROVIDER_UNAVAILABLE`, `SERVICE_STARTING`, `Unavailable` | try again shortly |

## On your side

| Code | Meaning |
| :-- | :-- |
| `CLIENT_CLOSED` | you disposed the account object |
| `STOPPED` | only in `TradeResult.ReadError`: a helper was stopped |
| `STREAM_ENDED`, `STREAM_SILENT` | only in `StreamReconnecting`: the stream subscribes again |

A refused **order** is not an exception. It is a command with state `Rejected` and an `ErrorCode`.

Reads are tried up to three times within `CallTimeout` when the service is briefly away. Sign-in, connect, disconnect and trading calls are never repeated. Redirects are never followed.
