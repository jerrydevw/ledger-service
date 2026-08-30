function uuid(   s, i, h) {
    h = "0123456789abcdef"; s = ""
    for (i = 1; i <= 32; i++) {
        if (i == 9 || i == 13 || i == 17 || i == 21) s = s "-"
        if (i == 13)      s = s "4"
        else if (i == 17) s = s substr("89ab", int(rand() * 4) + 1, 1)
        else              s = s substr(h, int(rand() * 16) + 1, 1)
    }
    return s
}

function json(tx, tp, amt, st, tss, aid, oid) {
    return "{\"transaction\":{\"id\":\"" tx "\",\"type\":\"" tp "\",\"amount\":" amt \
           ",\"currency\":\"BRL\",\"status\":\"" st "\",\"timestamp\":" tss "}," \
           "\"account\":{\"id\":\"" aid "\",\"owner\":\"" oid "\",\"created_at\":1634874339000000," \
           "\"status\":\"ENABLED\",\"balance\":{\"amount\":" amt ",\"currency\":\"BRL\"}}}"
}

function shufkey() {
    return sprintf("%09d%06d", int(rand() * 1000000000), int(rand() * 1000000))
}

function emit(a, dup,    ts, tss, amt, tp, st, line) {
    ts  = base + int(rand() * spread)
    tss = sprintf("%.0f", ts)
    amt = sprintf("%.2f", 0.01 + rand() * 19999.99)
    tp  = TYPE[int(rand() * 2) + 1]
    st  = ST[int(rand() * 3) + 1]

    line = acc[a] "\t" json(uuid(), tp, amt, st, tss, acc[a], own[a])
    print shufkey() "\t" line
    if (dup) print shufkey() "\t" line
}

BEGIN {
    srand(seed)
    spread = 3600 * 1000000
    split("CREDIT DEBIT", TYPE, " ")
    split("APPROVED DECLINED REJECTED", ST, " ")

    for (a = 1; a <= m; a++) { acc[a] = uuid(); own[a] = uuid() }

    for (i = 1; i <= n; i++) emit(int(rand() * m) + 1, i % 25 == 0)
    for (a = 1; a <= m; a++) emit(a, 0)
}
