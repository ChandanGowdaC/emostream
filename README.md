# emostream-concurrent-emoji-broadcast-over-event-driven-architecture


The project implements emostream, collecting incoming stream in a server then aggregating it in spark then forwarding the reduced emoji stream to the main_publisher which further forwards it to  cluster using pubsub model  which inturn forwards it to subscriber(each subscriber has a port), subscriber sends data to clients through sockets.
load balancing is implemented to distribute incoming clients across clusters 

Steps to run:

1st terminal
**redis-server --port 6380**
![WhatsApp Image 2024-11-19 at 23 20 10_a675f1da](https://github.com/user-attachments/assets/6cfb25b2-7dfb-4939-b41f-f0de6f1ac0f7)

2nd terminal
**server.py**
![WhatsApp Image 2024-11-19 at 23 20 49_a103f514](https://github.com/user-attachments/assets/f4a95018-68cc-4ef8-9fd7-07d4a62863e8)

3rd terminal
**main_publisher.py**
![WhatsApp Image 2024-11-19 at 23 23 08_f41fb46c](https://github.com/user-attachments/assets/c0c7e743-4bd3-46c6-ba7e-d2106d0d99fa)

4th terminal
**cluster1.py**
![WhatsApp Image 2024-11-19 at 23 23 26_44e45503](https://github.com/user-attachments/assets/656c7f11-e3e5-46f6-810e-8ab217763a4f)

5th terminal
**cluster2.py**
![WhatsApp Image 2024-11-19 at 23 23 47_c16dd846](https://github.com/user-attachments/assets/c8e37f17-75e2-418b-8ca5-7b48fc8fb777)

6th terminal
**subscriber1.py**
![WhatsApp Image 2024-11-19 at 23 24 11_00ba9193](https://github.com/user-attachments/assets/8360f2a2-ca98-4c95-9b26-f975a31b61c6)

7th terminal
**subscriber2.py**
![WhatsApp Image 2024-11-19 at 23 24 29_7ec258a1](https://github.com/user-attachments/assets/80fc5e17-e331-4563-89a3-408c1016c041)

8th terminal
**subscriber3.py**
![WhatsApp Image 2024-11-19 at 23 24 47_705a78f2](https://github.com/user-attachments/assets/e6639d3f-5844-4ab8-823c-60107860dcee)

9th terminal
**subscriber4.py**
![WhatsApp Image 2024-11-19 at 23 25 04_f4eca15e](https://github.com/user-attachments/assets/9146c7a3-1226-4f76-aac6-b3ed59858a2f)

10th terminal
**spark.py**
![WhatsApp Image 2024-11-19 at 23 21 14_b4ae5feb](https://github.com/user-attachments/assets/ac1f2a9e-8319-41e0-bf38-a189f91d52c3)

11th terminal onwards
**client.py**


**first client**
![WhatsApp Image 2024-11-19 at 23 26 12_c049afce](https://github.com/user-attachments/assets/36567f60-0c48-450e-b684-9850c5d53aa0)


**second client**
![WhatsApp Image 2024-11-19 at 23 26 41_f6d00eac](https://github.com/user-attachments/assets/87d98293-7e11-4dfc-a4ea-164c70e6015b)


**graceful exit**
![WhatsApp Image 2024-11-19 at 23 25 41_94a87e3c](https://github.com/user-attachments/assets/dc724409-7b11-4d57-b263-cd951cf2d7cf)


**thrid client after one exits**
![WhatsApp Image 2024-11-19 at 23 26 59_52f9b131](https://github.com/user-attachments/assets/dd2cf5cb-6309-4815-bfab-913abaa69c83)
