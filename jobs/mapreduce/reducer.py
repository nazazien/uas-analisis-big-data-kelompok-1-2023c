#!/usr/bin/env python
from __future__ import print_function

import sys

current_word = None
current_count = 0
for line in sys.stdin: #baca data mapper yang udah dikelompokkan
    word, count = line.strip().split("\t", 1)
    count = int(count)
    if word == current_word:
        current_count += count #menjumlahkan kemunculan kata yang sama
    else:
        if current_word is not None:
            sys.stdout.write("{}\t{}\n".format(current_word, current_count))
        current_word = word
        current_count = count

if current_word is not None:
    sys.stdout.write("{}\t{}\n".format(current_word, current_count)) #menghasilkan frekuensi akhir kata
