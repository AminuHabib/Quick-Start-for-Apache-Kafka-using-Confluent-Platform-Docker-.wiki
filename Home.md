Welcome to the Quick-Start-for-Apache-Kafka-using-Confluent-Platform-Docker- wiki!

## Step 1: Download and Start Confluent Platform Using Docker
1. Download or copy the contents of the Confluent Platform all-in-one Docker Compose file, for example:
```
curl --silent --output docker-compose.yml \
  https://raw.githubusercontent.com/confluentinc/cp-all-in-one/6.1.1-post/cp-all-in-one/docker-compose.yml
````
2. Start Confluent Platform with the ``-d`` option to run in detached mode:
````
docker-compose up -d
````

3. To verify that the services are up and running:
````
docker-compose ps
````

## Step 2: Create Kafka Topics
Create Kafka topics using Confluent Control Center. Confluent Control Center provides the functionality for building and monitoring production data pipelines and event streaming applications.

1. Navigate to the Control Center web interface at http://localhost:9021.

2. Click the **controlcenter.cluster** tile.
![](https://docs.confluent.io/platform/current/_images/c3-landing-page.png)
3. In the navigation bar, click **Topics** to open the topics list, and then click **Add a topic**.
![](https://docs.confluent.io/platform/current/_images/c3-create-topic.png)
4. In the Topic name field, specify ``pageviews`` and click **Create with defaults**.
Note that topic names are case-sensitive.
![](https://docs.confluent.io/platform/current/_images/c3-create-topic-name.png)
5. In the navigation bar, click **Topics** to open the topics list, and then click **Add a topic**.
6. In the Topic name field, specify ``users`` and click **Create with defaults**.

## Step 3: Install a Kafka Connector and Generate Sample Data
1. Run the first instance of the **Kafka Connect Datagen** connector to produce Kafka data to the pageviews topic in AVRO format.
* In the navigation bar, click **Connect**.

* Click the ``connect-default`` cluster in the **Connect Clusters** list.

* Click **Add connector**.

* Select the ``DatagenConnector`` tile.
* In the **Name** field, enter ``datagen-pageviews`` as the name of the connector.

* Enter the following configuration values:
a. **Key converter class:** ``org.apache.kafka.connect.storage.StringConverter``.
b. **kafka.topic:** ``pageviews``.
c. **max.interval:** ``100``.
d. **quickstart:** ``pageviews``.
* Click **Continue**.
* Review the connector configuration and click Launch.
2. Run the second instance of the **Kafka Connect Datagen** connector to produce Kafka data to the ``users`` topic in AVRO format.
* In the navigation bar, click Connect.
* Click the connect-default cluster in the Connect Clusters list.
* Click Add connector.
* Select the DatagenConnector tile.
* In the **Name** field, enter ``datagen-users`` as the name of the connector.
* Enter the following configuration values:
a. **Key converter class:** ``org.apache.kafka.connect.storage.StringConverter``
b. **kafka.topic:** ``users``
c. **max.interval:** ``1000``
d. **quickstart:** ``users``
* Click **Continue**.
* Review the connector configuration and click **Launch**.
## Step 4: Create and Write to a Stream and Table using ksqlDB
### Create Streams and Tables
In this step, we use **ksqlDB** to create a stream for the ``pageviews`` topic and a table for the ``users`` topic.
1. In the navigation bar, click **ksqlDB**.
2. Select the ``ksqlDB`` application.
3. Copy the following code into the editor window and click **Run query** to create the PAGEVIEWS stream. Stream names are not case-sensitive.
````
CREATE STREAM PAGEVIEWS
   (VIEWTIME BIGINT, USERID VARCHAR, PAGEID varchar)
   WITH (KAFKA_TOPIC='pageviews', VALUE_FORMAT='AVRO');
````
4. The following code into the editor window and click **Run query** to create the USERS table. Table names are not case-sensitive.
````
CREATE TABLE USERS
   (USERID VARCHAR PRIMARY KEY, REGISTERTIME BIGINT, GENDER VARCHAR, REGIONID VARCHAR)
   WITH (KAFKA_TOPIC='users', VALUE_FORMAT='AVRO');
````
### Queries

1. In the **Editor** tab, click **Add query properties** to add a custom query property.
2. Set the ``auto.offset.reset`` parameter to ``Earliest``.
The setting instructs ksqlDB queries to read all available topic data from the beginning. This configuration is used for each subsequent query.
3. Create the following queries.
* Click **Stop** to stop the current running query.
* Create a non-persistent query that returns data from a stream with the results limited to a maximum of three rows:
The following query in the editor:
````
SELECT PAGEID FROM PAGEVIEWS EMIT CHANGES LIMIT 3;
````
* Click **Run query**.
* A persistent query (as a stream) that filters the ``PAGEVIEWS`` stream for female users. The results from this query are written to the Kafka ``PAGEVIEWS_FEMALE`` topic:
The following query in the editor:
````
CREATE STREAM PAGEVIEWS_FEMALE
   AS SELECT USERS.USERID AS USERID, PAGEID, REGIONID
   FROM PAGEVIEWS LEFT JOIN USERS ON PAGEVIEWS.USERID = USERS.USERID
   WHERE GENDER = 'FEMALE'
   EMIT CHANGES;
````
* Click **Run query**.
* A persistent query where ``REGIONID`` ends with ``8`` or ``9``. Results from this query are written to the Kafka topic named ``pageviews_enriched_r8_r9`` as explicitly specified in the query:
The following query in the editor:
````
CREATE STREAM PAGEVIEWS_FEMALE_LIKE_89
   WITH (kafka_topic='pageviews_enriched_r8_r9', value_format='AVRO')
   AS SELECT * FROM PAGEVIEWS_FEMALE
   WHERE REGIONID LIKE '%_8' OR REGIONID LIKE '%_9'
   EMIT CHANGES;
````
* Click Run query.
* A persistent query that counts the ``PAGEVIEWS`` for each ``REGION`` and ``GENDER`` combination in a tumbling window of 30 seconds when the count is greater than 1. Because the procedure is grouping and counting, the result is now a table, rather than a stream. Results from this query are written to a Kafka topic called ``PAGEVIEWS_REGIONS``:
````
CREATE TABLE PAGEVIEWS_REGIONS
   AS SELECT GENDER, REGIONID , COUNT(*) AS NUMUSERS
   FROM PAGEVIEWS LEFT JOIN USERS ON PAGEVIEWS.USERID = USERS.USERID
   WINDOW TUMBLING (size 30 second)
   GROUP BY GENDER, REGIONID
   HAVING COUNT(*) > 1
   EMIT CHANGES;
````
* Click **Run query**.
* Click the **Running queries** tab. You should see the following persisted queries:
a. PAGEVIEWS_FEMALE
b. PAGEVIEWS_FEMALE_LIKE_89
c. PAGEVIEWS_REGIONS
* Click the **Editor** tab. The **All available streams and tables** pane shows all of the streams and tables that you can access.
* In the **All available streams and tables** section, click **KSQL_PROCESSING_LOG** to view the stream’s schema, including nested data structures.

### Run Queries
1. In the **Streams** tab, select the ``PAGEVIEWS_FEMALE`` stream.
2. Click **Query stream**.
The editor opens, and the streaming output of the query displays.
3. Click **Stop** to stop the output generation.
4. In the **Tables** tab, select ``PAGEVIEWS_REGIONS`` table.
5. Click **Query table**.

The editor opens, and the streaming output of the query displays.

6. Click **Stop** to stop the output generation.

## Step 5: Monitor Consumer Lag
1. In the navigation bar, click Consumers to view the consumers created by ksqlDB.
2. Click the consumer group ID to view details for the ``_confluent-ksql-default_query_CSAS_PAGEVIEWS_FEMALE_5`` consumer group.
From the page, you can see the consumer lag and consumption values for your streaming query.

## Step 6: Stop Confluent Containers and Clean Up
When you are done working with Docker, you can stop and remove Docker containers and images.
1. Run the following command to stop the Docker containers for Confluent:
````
docker-compose stop
````
2. After stopping the Docker containers, run the following commands to prune the Docker system. Running these commands deletes containers, networks, volumes, and images, freeing up disk space:
````
docker system prune -a --volumes --filter "label=io.confluent.docker"
````