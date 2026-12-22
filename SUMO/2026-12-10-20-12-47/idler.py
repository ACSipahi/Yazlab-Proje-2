import traci
traci.start(['sumo', '-c', 'osm.sumocfg'])
for tl in traci.trafficlight.getIDList():
    print(tl, "->", sorted({l[0][0].split('_')[0] for l in traci.trafficlight.getControlledLinks(tl) if l}))
traci.close()
