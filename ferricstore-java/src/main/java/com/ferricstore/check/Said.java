package com.ferricstore.check;

/** What a message says: what is wrong, the reason, and the way to correct it. */
record Said(String message, String why, String fix) {}
