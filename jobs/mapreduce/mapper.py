#!/usr/bin/env python
from __future__ import print_function

import sys
import json
import re

try:
    string_types = (basestring,)
except NameError:
    string_types = (str,)

for line in sys.stdin:
    try:
        review = json.loads(line) #ini baca setiap baris JSON
        text = review.get("text", "") #ambil isi kolom text
        if not isinstance(text, string_types) or not text.strip():
            continue
        words = re.findall(r"[a-zA-Z]+", text.lower()) #misahin kata dan mengubah ke huruf kecil
        for word in words:
            sys.stdout.write("{}\t1\n".format(word)) #menghasilkan pasangan kata dan angka 1
    except (ValueError, AttributeError):
        continue