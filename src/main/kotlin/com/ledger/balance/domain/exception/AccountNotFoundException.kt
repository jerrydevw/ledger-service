package com.ledger.balance.domain.exception

import java.util.UUID

class AccountNotFoundException(val accountId: UUID) :
    RuntimeException("no balance found for account $accountId")
