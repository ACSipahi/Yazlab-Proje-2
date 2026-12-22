"""Üç senaryo haritasında junction_C_1 ve junction_C_2 kavşaklarına trafik ışığı ekler.

netconvert (SUMO ile birlikte gelir) kullanılır. Özgün yol ağı osm.net.orig.xml.gz olarak saklanır,
böylece işlem tekrar çalıştırılabilir. Kullanım (Yazlab-Proje-2 klasöründen):
    py tools\\add_c_lights.py
"""
import os
import shutil
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
FOLDERS = ["2026-12-10-20-12-47", "2026-12-10-20-01-16", "2026-12-10-20-14-21"]
JUNCTIONS = "junction_C_1,junction_C_2"

for name in FOLDERS:
    d = os.path.join(ROOT, "SUMO", name)
    net = os.path.join(d, "osm.net.xml.gz")
    orig = os.path.join(d, "osm.net.orig.xml.gz")
    if not os.path.exists(orig):
        shutil.copyfile(net, orig)               # özgün ağı bir kez yedekle
    r = subprocess.run(["netconvert", "-s", orig, "--tls.set", JUNCTIONS,
                        "--tls.default-type", "static", "-o", net, "--no-warnings"],
                       capture_output=True, text=True)
    print(name, "tamam" if r.returncode == 0 else "HATA\n" + r.stderr[-500:])
    if r.returncode != 0:
        sys.exit(1)
