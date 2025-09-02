•	Verificar Docker: 
  Abir una terminal en el directorio raíz de la solución (AntifraudSolution) y ejecutar el siguiente comando para listar los contenedores en ejecución:
    docker ps
Respuesta Esperada: Deberías ver los contenedores para postgres, zookeeper y kafka en estado "Up".
•	Verificar Servicios de .NET: 
  Iniciar la solución desde Visual Studio. 
  El proyecto TransactionApi abrirá Swagger UI en tu navegador, y el proyecto AntiFraudService se ejecutará en una ventana de consola separada.
