# SPRING BOOT - SPRING BATCH PARTITIONING - EXAMPLE

## Synopsis

A Spring Boot application demonstrating Spring Batch Partitioning to process multiple files in a directory concurrently.

## Key Highlights

- Optimized Configuration: Uses Java-Based Configuration style with `@Configuration(proxyBeanMethods = false)` to avoid the creation of CGLIB Proxy for BatchConfiguration, forcing the use of `References as Parameters` instead of `Methods as Parameters` giving more flexibility and decoupling our beans.

  - Example of Java-Based Configuration style with `Methods as Parameters`
  
  ```java
     @Configuration
     public class AppConfig {
    
         @Bean
         public DataSource dataSource() {
             ...
         }
        
         @Bean
         public MyRepository myRepository() {
             return new MyRepositoryImpl(dataSource());
         }
     }
  ```
  
  - Example of Java-Based Configuration style with `References as Parameters`
  
  ```java
     @Configuration(proxyBeanMethods = false)
     public class AppConfig {

         @Bean
         public DataSource dataSource() {
             ...
         }
    
         @Bean
         public MyRepository myRepository(DataSource dataSource) {
             return new MyRepositoryImpl(dataSource);
         }
     }
  ```

- Performance: Reduces memory consumption and startup time.

## Motivation

I wanted to do a Spring Boot Application that uses Spring Batch Partitioning.

## How to run the job

When the application is launched, it will wait until it receives the request:
- `http://localhost:8080/getThings`

## How is structured

You can put any number of files within the sub-directory `"\data\inbound"` of the working `(root)` directory, and the files will be read by this application.

<p>
    <img src="images/directory-structure.png" alt="Directory Structure" width="700">
</p>


The only restriction for the files is that they need to have 3 columns separated by a delimiter. In this project we use the vertical bar or pipe `"|"`. The first two lines of the files are not considered, they are skipped.

<p>
    <img src="images/animals-file-structure.png" alt="Animals File Structure" width="700">
</p>

## How it works

In this Spring Batch application, the Partitioner `(MultiFilePartitioner)` represents (maps) the `"data/inbound"` directory structure and creates an isolated `ExecutionContext` for each file inside that directory.

<p>
    <img src="images/files-structure.jpg" alt="Directory and Files Structure" width="200">
</p>

The Master Step then distributes those `ExecutionContext` to parallel @StepScope Slave Steps via a `ThreadPoolTaskExecutor`, so each file is read, processed, and written independently.

Each Slave Step is configured as **`Chunk Oriented Processing`**.

`Chunk Oriented Processing` refers to reading the data one at a time and creating `'chunks'` that are optionally processed out.

Then processing the same data one at a time and also creating `'chunks'` that are written out within a transaction boundary. 

Once the number of items read by the ItemReader equals the commit interval the entire `read chunk` is received by the optional ItemProcessor and this `chunk` is processed item by item, creating another `processed chunk` then the entire `processed chunk` is written out by the ItemWriter, and then the transaction is committed.

The following image shows the process when ItemReader, ItemProcessor, ItemWriter are registered in the step:

<p>
    <img src="images/chunk-oriented-processing-with-item-processor.png" alt="Chunk Oriented Processing" width="700">
</p>

The following pseudo code shows how this is implemented in a simplified form:

```java
List items = new ArrayList();
for (int i = 0; i < commitInterval; i++) {
    Object item = itemReader.read();
    
    if (item != null) {
        items.add(item);
    }
}

List processedItems = new ArrayList();
for (Object item: items){
    Object processedItem = itemProcessor.process(item);
    
    if (processedItem != null) {
        processedItems.add(processedItem);
    }
}

itemWriter.write(processedItems);
```

You can change the commit interval in the property `spring.batch.properties.commit-interval=2` in the `application.properties` file.

Currently, the value of the commit interval is **2**, which defines the number of rows from each file that will be read and processed before writing.

With our 3 inbound files (`animals.txt`, `devices.txt`, and `numbers.txt`), every 2 rows of each file are read and processed, resulting in an `items.size()` of **2**, which is the entire `chunk` that will be written out by the `ItemWriter`, all within a transaction boundary.

## Partitioning Overview

<p>
    <img src="images/partitioning-overview.png" alt="Partitioning Overview" width="700">
</p>

In general:

<p>
    <img src="images/partitioner-master-slave-steps.png" alt="Partitioner Master Slave Steps" width="700">
</p>

In our code:

<p>
    <img src="images/partition-master-slave-steps.jpg" alt="Partition Master Slave Steps" width="700">
</p>



## Partitioner

Is an interface:

```java
public interface Partitioner {
    Map<String, ExecutionContext> partition(int gridSize);
}
```

Its purpose is to generate execution contexts as input parameters for new step executions only.

The ExecutionContext is just a bag of name-value pairs.

## ExecutionContext

The class is implemented like this:

```java
public class ExecutionContext implements Serializable {

    private volatile boolean dirty = false;

    private final Map<String, Object> map;

    public ExecutionContext() {
        this.map = new ConcurrentHashMap<>();
    }

    public ExecutionContext(Map<String, Object> map) {
        this.map = new ConcurrentHashMap<>(map);
    }

    public ExecutionContext(ExecutionContext executionContext) {
        this();
        if (executionContext == null) {
            return;
        }
        for (Entry<String, Object> entry : executionContext.entrySet()) {
            this.map.put(entry.getKey(), entry.getValue());
        }
    }
    
    ...
}
```

`ExecutionContext` uses a Design Principle: `"Favor composition over inheritance"`.

**Composition** in Java is a design technique used to establish a "has-a relationship" between classes.

In composition, one class contains another class.

It provides better flexibility, code reusability, and maintainability.

`ExecutionContext` has a `Map<String, Object>` that is implemented as a `ConcurrentHashMap`.

## MultiFilePartitioner

Our implementation of `Partitioner` is called `MultiFilePartitioner`:

```java
public class MultiFilePartitioner implements Partitioner {

    private final String inboundDir;
    
    public MultiFilePartitioner(String inboundDir) {
        this.inboundDir = inboundDir;
    }

    public Map<String, ExecutionContext> partition(int gridSize) {
        Map<String, ExecutionContext> partitionMap = new HashMap<>();
        File dir = new File(inboundDir);

        if (dir.isDirectory()) {
            File[] files = dir.listFiles();

            for (File file : files) {
                ExecutionContext context = new ExecutionContext();
                context.put("fileResource", file.toURI().toString());
                partitionMap.put(file.getName(), context);
            }
        }

        return partitionMap;
    }
}
```

For the return type of `Map<String, ExecutionContext>` we have:
- Key (String) is the name of the file
- Value (ExecutionContext) it has a Map<String, Object>, which Key (String) is called "fileResource" and the Value (Object) is the pathname to the file as a String

Map<String, ExecutionContext>:
- Key: animals.txt
- Value: ExecutionContext
  - Key: "fileResource"
  - Value: "file:/Users/rac/RAC/GitHub/spring-boot-spring-batch-multifile-partitioner-annotation-based/data/inbound/animals.txt"

- Key: devices.txt
- Value: ExecutionContext
  - Key: "fileResource"
  - Value: "file:/Users/rac/RAC/GitHub/spring-boot-spring-batch-multifile-partitioner-annotation-based/data/inbound/devices.txt"

- Key: numbers.txt
- Value: ExecutionContext
  - Key: "fileResource"
  - Value: "file:/Users/rac/RAC/GitHub/spring-boot-spring-batch-multifile-partitioner-annotation-based/data/inbound/numbers.txt"

<p>
    <img src="images/MultiFilePartitioner.jpg" alt="MultiFilePartitioner" width="700">
</p>

### Concurrency Configuration (`ThreadPoolTaskExecutor`)

Instead of using `SimpleAsyncTaskExecutor` (which creates an unbounded number of threads and does not reuse them), this project uses a bounded `ThreadPoolTaskExecutor` to safely manage parallel execution of the Slave Steps:

* **`corePoolSize = 2`:** Keeps 2 active worker threads (`slave-pool-1` and `slave-pool-2`), meaning **2 files are processed simultaneously**.
* **`queueCapacity = 200`:** Any additional files beyond the core pool size (such as the 3rd file in our test run) wait in the queue until one of the active threads finishes its file.
* **`maxPoolSize = 6`:** Allows the pool to scale up to 6 concurrent threads only if all 200 queue slots become full during high-volume spikes.

## Class Diagram

<p>
    <img src="images/ClassDiagram.jpg" alt="Class Diagram" width="700">
</p>

## Console output

```log

  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
( ( )\___ | '_ | '_| | '_ \/ _` | \ \ \ \
 \\/  ___)| |_)| | | | | || (_| |  ) ) ) )
  '  |____| .__|_| |_|_| |_\__, | / / / /
 =========|_|==============|___/=/_/_/_/
 :: Spring Boot ::                (v2.5.4)

2026-11-27 14:33:27.222  INFO 28924 --- [           main] rafael.alcocer.caldera.Application       : Starting Application using Java 1.8.0_442 on MacBook-Pro-de-Rafael.local with PID 28924 (/Users/rac/RAC/GitHub/spring-boot-spring-batch-multifile-partitioner-annotation-based/target/classes started by rac in /Users/rac/RAC/GitHub/spring-boot-spring-batch-multifile-partitioner-annotation-based)
2026-11-27 14:33:27.223  INFO 28924 --- [           main] rafael.alcocer.caldera.Application       : No active profile set, falling back to default profiles: default
2026-11-27 14:33:27.817  INFO 28924 --- [           main] o.s.b.w.embedded.tomcat.TomcatWebServer  : Tomcat initialized with port(s): 8080 (http)
2026-11-27 14:33:27.823  INFO 28924 --- [           main] o.apache.catalina.core.StandardService   : Starting service [Tomcat]
2026-11-27 14:33:27.824  INFO 28924 --- [           main] org.apache.catalina.core.StandardEngine  : Starting Servlet engine: [Apache Tomcat/9.0.52]
2026-11-27 14:33:27.864  INFO 28924 --- [           main] o.a.c.c.C.[Tomcat].[localhost].[/]       : Initializing Spring embedded WebApplicationContext
2026-11-27 14:33:27.865  INFO 28924 --- [           main] w.s.c.ServletWebServerApplicationContext : Root WebApplicationContext: initialization completed in 615 ms
2026-11-27 14:33:27.993  INFO 28924 --- [           main] com.zaxxer.hikari.HikariDataSource       : HikariPool-1 - Starting...
2026-11-27 14:33:27.996  WARN 28924 --- [           main] com.zaxxer.hikari.util.DriverDataSource  : Registered driver with driverClassName=org.hsqldb.jdbcDriver was not found, trying direct instantiation.
2026-11-27 14:33:28.182  INFO 28924 --- [           main] com.zaxxer.hikari.pool.PoolBase          : HikariPool-1 - Driver does not support get/set network timeout for connections. (característica no soportada)
2026-11-27 14:33:28.183  INFO 28924 --- [           main] com.zaxxer.hikari.HikariDataSource       : HikariPool-1 - Start completed.
2026-11-27 14:33:28.386  INFO 28924 --- [           main] o.s.b.c.r.s.JobRepositoryFactoryBean     : No database type set, using meta data indicating: HSQL
2026-11-27 14:33:28.395  INFO 28924 --- [           main] o.s.b.c.l.support.SimpleJobLauncher      : No TaskExecutor has been set, defaulting to synchronous executor.
2026-11-27 14:33:28.433  INFO 28924 --- [           main] o.s.b.w.embedded.tomcat.TomcatWebServer  : Tomcat started on port(s): 8080 (http) with context path ''
2026-11-27 14:33:28.439  INFO 28924 --- [           main] rafael.alcocer.caldera.Application       : Started Application in 6.472 seconds (JVM running for 6.777)
2026-11-27 14:33:33.376  INFO 28924 --- [nio-8080-exec-1] o.a.c.c.C.[Tomcat].[localhost].[/]       : Initializing Spring DispatcherServlet 'dispatcherServlet'
2026-11-27 14:33:33.376  INFO 28924 --- [nio-8080-exec-1] o.s.web.servlet.DispatcherServlet        : Initializing Servlet 'dispatcherServlet'
2026-11-27 14:33:33.378  INFO 28924 --- [nio-8080-exec-1] o.s.web.servlet.DispatcherServlet        : Completed initialization in 2 ms
2026-11-27 14:33:33.421  INFO 28924 --- [nio-8080-exec-1] o.s.b.c.l.support.SimpleJobLauncher      : Job: [SimpleJob: [name=partitionJob]] launched with the following parameters: [{time=1795811613391}]
##### BEFORE JOB
2026-11-27 14:33:33.441  INFO 28924 --- [nio-8080-exec-1] o.s.batch.core.job.SimpleStepHandler     : Executing step: [partitionSlaveStep]
2026-11-27 14:33:33.444  INFO 28924 --- [nio-8080-exec-1] r.a.c.s.b.s.p.MultiFilePartitioner       : ##### MultiFilePartitioner...
2026-11-27 14:33:33.444  INFO 28924 --- [nio-8080-exec-1] r.a.c.s.b.s.p.MultiFilePartitioner       : ##### MultiFilePartitioner... inboundDir: data/inbound
2026-11-27 14:33:33.444  INFO 28924 --- [nio-8080-exec-1] r.a.c.s.b.s.p.MultiFilePartitioner       : ##### MultiFilePartitioner... dir.isDirectory(): true
2026-11-27 14:33:33.444  INFO 28924 --- [nio-8080-exec-1] r.a.c.s.b.s.p.MultiFilePartitioner       : ##### MultiFilePartitioner... file: data/inbound/devices.txt
%%%%%% file.toURI(): file:/Users/rac/RAC/GitHub/spring-boot-spring-batch-multifile-partitioner-annotation-based/data/inbound/devices.txt
2026-11-27 14:33:33.444  INFO 28924 --- [nio-8080-exec-1] r.a.c.s.b.s.p.MultiFilePartitioner       : ##### MultiFilePartitioner... file: data/inbound/numbers.txt
%%%%%% file.toURI(): file:/Users/rac/RAC/GitHub/spring-boot-spring-batch-multifile-partitioner-annotation-based/data/inbound/numbers.txt
2026-11-27 14:33:33.444  INFO 28924 --- [nio-8080-exec-1] r.a.c.s.b.s.p.MultiFilePartitioner       : ##### MultiFilePartitioner... file: data/inbound/animals.txt
%%%%%% file.toURI(): file:/Users/rac/RAC/GitHub/spring-boot-spring-batch-multifile-partitioner-annotation-based/data/inbound/animals.txt
##### Reader... doRead()... thing.getName(): One
##### Reader... doRead()... thing.getName(): Dog
##### Reader... doRead()... thing.getName(): Two
##### Reader... doRead()... thing.getName(): Cat
##### Processor... process()... thing.getName(): Dog
##### Processor... process()... thing.getName(): One
##### Processor... process()... jsonObject.toString(): {"description":"Is a domesticated descendant of the grey wolf","id":"00001","name":"Dog"}
##### Processor... process()... jsonObject.toString(): {"description":"Number One","id":"00001","name":"One"}
##### Processor... process()... thing.getName(): Two
##### Processor... process()... thing.getName(): Cat
##### Processor... process()... jsonObject.toString(): {"description":"Is a domestic species of small carnivorous mammal","id":"00002","name":"Cat"}
##### Processor... process()... jsonObject.toString(): {"description":"Number Two","id":"00002","name":"Two"}
##### Writer... write()... Executing: partitionSlaveStep:numbers.txt
##### Writer... write()... Executing: partitionSlaveStep:animals.txt
##### Writer... write()... items: [{"description":"Number One","id":"00001","name":"One"}, {"description":"Number Two","id":"00002","name":"Two"}]
##### Writer... write()... items.size(): 2
##### Writer... write()... items: [{"description":"Is a domesticated descendant of the grey wolf","id":"00001","name":"Dog"}, {"description":"Is a domestic species of small carnivorous mammal","id":"00002","name":"Cat"}]
##### Writer... write()... items.size(): 2
##### Reader... doRead()... thing.getName(): Three
##### Reader... doRead()... thing.getName(): Four
##### Processor... process()... thing.getName(): Three
##### Processor... process()... jsonObject.toString(): {"description":"Number Three","id":"00003","name":"Three"}
##### Processor... process()... thing.getName(): Four
##### Processor... process()... jsonObject.toString(): {"description":"Numbre Four","id":"00004","name":"Four"}
##### Writer... write()... Executing: partitionSlaveStep:numbers.txt
##### Writer... write()... items: [{"description":"Number Three","id":"00003","name":"Three"}, {"description":"Numbre Four","id":"00004","name":"Four"}]
##### Writer... write()... items.size(): 2
##### Reader... doRead()... thing.getName(): Lion
##### Reader... doRead()... thing.getName(): Dolphin
##### Processor... process()... thing.getName(): Lion
##### Processor... process()... jsonObject.toString(): {"description":"Is a large cat of the genus Panthera native to Africa and India","id":"00003","name":"Lion"}
##### Processor... process()... thing.getName(): Dolphin
##### Processor... process()... jsonObject.toString(): {"description":"is the common name of aquatic mammals within the infraorder Cetacea","id":"00004","name":"Dolphin"}
##### Writer... write()... Executing: partitionSlaveStep:animals.txt
##### Writer... write()... items: [{"description":"Is a large cat of the genus Panthera native to Africa and India","id":"00003","name":"Lion"}, {"description":"is the common name of aquatic mammals within the infraorder Cetacea","id":"00004","name":"Dolphin"}]
##### Writer... write()... items.size(): 2
##### Reader... doRead()... thing.getName(): Five
##### Reader... doRead()... thing.getName(): Six
##### Processor... process()... thing.getName(): Five
##### Processor... process()... jsonObject.toString(): {"description":"Number Five","id":"00005","name":"Five"}
##### Processor... process()... thing.getName(): Six
##### Processor... process()... jsonObject.toString(): {"description":"Number Six","id":"00006","name":"Six"}
##### Writer... write()... Executing: partitionSlaveStep:numbers.txt
##### Writer... write()... items: [{"description":"Number Five","id":"00005","name":"Five"}, {"description":"Number Six","id":"00006","name":"Six"}]
##### Writer... write()... items.size(): 2
##### Reader... doRead()... thing.getName(): Puma
##### Reader... doRead()... thing.getName(): Wolf
##### Processor... process()... thing.getName(): Puma
##### Processor... process()... jsonObject.toString(): {"description":"is a wild animal that is a member of the cat family","id":"00005","name":"Puma"}
##### Processor... process()... thing.getName(): Wolf
##### Processor... process()... jsonObject.toString(): {"description":"is a large canine native to Eurasia and North America","id":"00006","name":"Wolf"}
##### Writer... write()... Executing: partitionSlaveStep:animals.txt
##### Writer... write()... items: [{"description":"is a wild animal that is a member of the cat family","id":"00005","name":"Puma"}, {"description":"is a large canine native to Eurasia and North America","id":"00006","name":"Wolf"}]
##### Writer... write()... items.size(): 2
##### Reader... doRead()... thing.getName(): Seven
##### Reader... doRead()... thing.getName(): Eight
##### Processor... process()... thing.getName(): Seven
##### Processor... process()... jsonObject.toString(): {"description":"Number Seven","id":"00007","name":"Seven"}
##### Processor... process()... thing.getName(): Eight
##### Processor... process()... jsonObject.toString(): {"description":"Number Eight","id":"00008","name":"Eight"}
##### Writer... write()... Executing: partitionSlaveStep:numbers.txt
##### Writer... write()... items: [{"description":"Number Seven","id":"00007","name":"Seven"}, {"description":"Number Eight","id":"00008","name":"Eight"}]
##### Writer... write()... items.size(): 2
##### Reader... doRead()... thing.getName(): Nine
##### Reader... doRead()... thing.getName(): Ten
##### Processor... process()... thing.getName(): Nine
##### Processor... process()... jsonObject.toString(): {"description":"Number Nine","id":"00009","name":"Nine"}
##### Processor... process()... thing.getName(): Ten
##### Processor... process()... jsonObject.toString(): {"description":"Number Ten","id":"00010","name":"Ten"}
##### Writer... write()... Executing: partitionSlaveStep:numbers.txt
##### Writer... write()... items: [{"description":"Number Nine","id":"00009","name":"Nine"}, {"description":"Number Ten","id":"00010","name":"Ten"}]
##### Writer... write()... items.size(): 2
2026-11-27 14:33:33.554  INFO 28924 --- [   slave-pool-1] o.s.batch.core.step.AbstractStep         : Step: [partitionSlaveStep:animals.txt] executed in 100ms
##### Reader... doRead()... thing.getName(): Eleven
##### Processor... process()... thing.getName(): Eleven
##### Processor... process()... jsonObject.toString(): {"description":"Number Eleven","id":"00011","name":"Eleven"}
##### Writer... write()... Executing: partitionSlaveStep:numbers.txt
##### Writer... write()... items: [{"description":"Number Eleven","id":"00011","name":"Eleven"}]
##### Writer... write()... items.size(): 1
2026-11-27 14:33:33.557  INFO 28924 --- [   slave-pool-2] o.s.batch.core.step.AbstractStep         : Step: [partitionSlaveStep:numbers.txt] executed in 104ms
##### Reader... doRead()... thing.getName(): TV
##### Reader... doRead()... thing.getName(): Fan
##### Processor... process()... thing.getName(): TV
##### Processor... process()... jsonObject.toString(): {"description":"Is a telecommunication medium used for transmitting moving images in monochrome (black and white), or in color","id":"00001","name":"TV"}
##### Processor... process()... thing.getName(): Fan
##### Processor... process()... jsonObject.toString(): {"description":"Is a powered machine used to create a flow of air","id":"00002","name":"Fan"}
##### Writer... write()... Executing: partitionSlaveStep:devices.txt
##### Writer... write()... items: [{"description":"Is a telecommunication medium used for transmitting moving images in monochrome (black and white), or in color","id":"00001","name":"TV"}, {"description":"Is a powered machine used to create a flow of air","id":"00002","name":"Fan"}]
##### Writer... write()... items.size(): 2
##### Reader... doRead()... thing.getName(): Loudspeaker
##### Reader... doRead()... thing.getName(): Computer
##### Processor... process()... thing.getName(): Loudspeaker
##### Processor... process()... jsonObject.toString(): {"description":"Is an electroacoustic transducer","id":"00003","name":"Loudspeaker"}
##### Processor... process()... thing.getName(): Computer
##### Processor... process()... jsonObject.toString(): {"description":"Is a machine that can be programmed to carry out sequences of arithmetic or logical operations automatically","id":"00004","name":"Computer"}
##### Writer... write()... Executing: partitionSlaveStep:devices.txt
##### Writer... write()... items: [{"description":"Is an electroacoustic transducer","id":"00003","name":"Loudspeaker"}, {"description":"Is a machine that can be programmed to carry out sequences of arithmetic or logical operations automatically","id":"00004","name":"Computer"}]
##### Writer... write()... items.size(): 2
##### Reader... doRead()... thing.getName(): Radio
##### Reader... doRead()... thing.getName(): Antenna
##### Processor... process()... thing.getName(): Radio
##### Processor... process()... jsonObject.toString(): {"description":"Is the technology of signaling and communicating using radio waves","id":"00005","name":"Radio"}
##### Processor... process()... thing.getName(): Antenna
##### Processor... process()... jsonObject.toString(): {"description":"Is the interface between radio waves propagating through space and electric currents moving in metal conductors","id":"00006","name":"Antenna"}
##### Writer... write()... Executing: partitionSlaveStep:devices.txt
##### Writer... write()... items: [{"description":"Is the technology of signaling and communicating using radio waves","id":"00005","name":"Radio"}, {"description":"Is the interface between radio waves propagating through space and electric currents moving in metal conductors","id":"00006","name":"Antenna"}]
##### Writer... write()... items.size(): 2
2026-11-27 14:33:33.568  INFO 28924 --- [   slave-pool-1] o.s.batch.core.step.AbstractStep         : Step: [partitionSlaveStep:devices.txt] executed in 12ms
2026-11-27 14:33:33.569  INFO 28924 --- [nio-8080-exec-1] o.s.batch.core.step.AbstractStep         : Step: [partitionSlaveStep] executed in 128ms
##### BATCH JOB COMPLETED SUCCESSFULLY
2026-11-27 14:33:33.572  INFO 28924 --- [nio-8080-exec-1] o.s.b.c.l.support.SimpleJobLauncher      : Job: [SimpleJob: [name=partitionJob]] completed with the following parameters: [{time=1795811613391}] and the following status: [COMPLETED] in 138ms
```

## License

All work is under Apache 2.0 license