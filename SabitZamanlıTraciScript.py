import os
import sys
import pathlib
from pathlib import Path
if 'SUMO_HOME' in os.environ:
    tools = os.path.join(os.environ['SUMO_HOME'], 'tools')
    sys.path.append(tools)
else:
    sys.exit
import traci
#Kullanılacak sumo configlerin scripte göre konumları
script_directory = Path(__file__).resolve().parent
config_1_path = script_directory/"SUMO"/"2026-12-10-20-14-21"/"seritlerinkapanmasi.sumocfg"
config_2_path = script_directory/"SUMO"/"2026-12-10-20-12-47"/"normal.sumocfg"
config_3_path = script_directory/"SUMO"/"2026-12-10-20-01-16"/"yanyolkatilimartisi.sumocfg" 
#Kullanlıcak sumo simülasyonlarının configleri
Sumo_config_1 = [
    'sumo',
    '-c', config_1_path,
    '--step-length','1',
    '--random',
    '--start'
]
Sumo_config_2 = [
    'sumo',
    '-c', config_2_path,
    '--step-length','1',
    '--random',
    '--start'
]
Sumo_config_3 = [
    'sumo',
    '-c', config_3_path,
    '--step-length','1',
    '--random',
    '--start'
]
running_config = Sumo_config_1
running_simulation = 1
while running_simulation < 4:
 if running_simulation == 2 :
   running_config = Sumo_config_2
 if running_simulation == 3:
    running_config = Sumo_config_3
 traci.start(running_config)

 step_length = traci.simulation.getDeltaT()
 juction_A_average_wait_time = 0
 juction_B_average_wait_time = 0
 juction_C_average_wait_time_total = 0
 number_of_cars_in_juction_A = 0
 number_of_cars_in_juction_B = 0
 number_of_cars_in_juction_C = 0
 juction_A_total_cars_passed = 1
 juction_A_total_wait_time = 0
 juction_A_average_vehicle_speed = 0
 juction_B_total_cars_passed = 1
 juction_B_total_wait_time = 0
 juction_B_average_vehicle_speed = 0
 juction_C_average_vehicle_speed_total = 0
 juction_C_average_vehicle_speed_1 = 0
 juction_C_average_vehicle_speed_2 = 0
 juction_C_total_cars_passed = 1
 juction_C_total_wait_time = 0
 total_co2_emission = 0
 steps_taken = 0 
 while traci.simulation.getMinExpectedNumber() > 0 and steps_taken < 3600:
 
    
    traci.simulationStep()
    steps_taken += step_length
    #Karbondioksit emisyonunun hesaplanması
    for veh_id in traci.vehicle.getIDList():
        co2_emission = traci.vehicle.getCO2Emission(veh_id)
        total_co2_emission = total_co2_emission + (co2_emission * step_length)
    
    
    #Kavşaklara bağlı yolların bulunması
 
    incoming_edges_A = set(traci.junction.getIncomingEdges('junction_A')) 
 
    incoming_edges_B = set(traci.junction.getIncomingEdges('junction_B'))
 
    incoming_edges_C_1 = set(traci.junction.getIncomingEdges('junction_C_1'))
 
    incoming_edges_C_2 = set(traci.junction.getIncomingEdges('junction_C_2'))
 
    #Kavşaklardaki toplam araba sayılarının hesaplanması
    waiting_cars_A = sum(
       traci.edge.getLastStepVehicleNumber(edge) for edge in incoming_edges_A
    )
 
    waiting_cars_B = sum(
    traci.edge.getLastStepVehicleNumber(edge) for edge in incoming_edges_B
    )
    
    waiting_cars_C_1 = sum(
    traci.edge.getLastStepVehicleNumber(edge) for edge in incoming_edges_C_1
    )
 
    waiting_cars_C_2 = sum(
       traci.edge.getLastStepVehicleNumber(edge) for edge in incoming_edges_C_2
    )
 
    waiting_cars_C_total = waiting_cars_C_1 + waiting_cars_C_2
 
    #Kavşaklardaki arabaların ortalama hızlarının hesaplanması
    
    for edge in incoming_edges_A :
       vehicles_in_junction_A = traci.edge.getLastStepVehicleIDs(edge)
       for veh_id in vehicles_in_junction_A:
        juction_A_average_vehicle_speed = traci.vehicle.getSpeed(veh_id)/waiting_cars_A
        
    
    for edge in incoming_edges_B :
        vehicles_in_junction_B = traci.edge.getLastStepVehicleIDs(edge)
        for veh_id in vehicles_in_junction_B:
         juction_B_average_vehicle_speed = traci.vehicle.getSpeed(veh_id)/waiting_cars_B
        
     
    for edge in incoming_edges_C_1 :
           vehicles_in_junction_C_1 = traci.edge.getLastStepVehicleIDs(edge)
           for veh_id in vehicles_in_junction_C_1:
            juction_C_average_vehicle_speed_1 = traci.vehicle.getSpeed(veh_id)/waiting_cars_C_1
            
    
    for edge in incoming_edges_C_2 :
           vehicles_in_junction_C_2 = traci.edge.getLastStepVehicleIDs(edge)
           for veh_id in vehicles_in_junction_C_2:
            juction_C_average_vehicle_speed_2 = traci.vehicle.getSpeed(veh_id)/waiting_cars_C_2
            
    
    juction_C_average_vehicle_speed_total = juction_C_average_vehicle_speed_1 + juction_C_average_vehicle_speed_2         
    #Kavşakta ortalama bekleme sürelerinin hesaplanması  
    
    for edge in incoming_edges_A:
       vehicles_in_junction_A = traci.edge.getLastStepVehicleIDs(edge)
       for veh_id in vehicles_in_junction_A:
        juction_A_total_wait_time += traci.vehicle.getWaitingTime(veh_id)
        juction_A_total_cars_passed += 1
    juction_A_average_wait_time = int(juction_A_total_wait_time/juction_A_total_cars_passed*1000)

    for edge in incoming_edges_B:
          vehicles_in_junction_B = traci.edge.getLastStepVehicleIDs(edge)
          for veh_id in vehicles_in_junction_B:
           juction_B_total_wait_time += traci.vehicle.getWaitingTime(veh_id)
           juction_B_total_cars_passed += 1
    juction_B_average_wait_time = int(juction_B_total_wait_time/juction_B_total_cars_passed*1000)

    for edge in incoming_edges_C_1:
              vehicles_in_junction_C_1 = traci.edge.getLastStepVehicleIDs(edge)
              for veh_id in vehicles_in_junction_C_1:
               juction_C_total_wait_time += traci.vehicle.getWaitingTime(veh_id)
               juction_C_total_cars_passed += 1
    
    
    for edge in incoming_edges_C_2:
              vehicles_in_junction_C_2 = traci.edge.getLastStepVehicleIDs(edge)
              for veh_id in vehicles_in_junction_C_2:
               juction_C_total_wait_time += traci.vehicle.getWaitingTime(veh_id)
               juction_C_total_cars_passed += 1
     
    juction_C_average_wait_time_total = int(juction_C_total_wait_time/juction_C_total_cars_passed * 1000)
    #Test için gelen verilerin yazılması
    print(f"Total cars at {'junction A'}: {waiting_cars_A} their average speed is {int(juction_A_average_vehicle_speed)}m/s and the average wait time of the junction is {juction_A_average_wait_time}ms\n")
    print(f"Total cars at {'junction B'}: {waiting_cars_B} their average speed is {int(juction_B_average_vehicle_speed)}m/s and the average wait time of the junction is {juction_B_average_wait_time}ms\n")
    print(f"Total cars at {'junction C'}: {waiting_cars_C_total} their average speed is {int(juction_C_average_vehicle_speed_total)}m/s and the average wait time of the junction is {juction_C_average_wait_time_total}ms\n")
 print(total_co2_emission)
 running_simulation += 1
 traci.close()
 