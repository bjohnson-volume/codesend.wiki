package com.volumeintegration.va.cyberflow.tasks;


import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3Client;
import com.amazonaws.services.s3.model.*;
import va.task.MessagePublisher;
import va.task.ScheduledTask;
import va.task.TaskContext;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

public class BucketReader implements ScheduledTask {

  private static final Logger LOGGER = Logger.getLogger(BucketReader.class.getName());
  private static final String TOPIC_ALIAS = "output";

  private String bucketName;
  private String accessKey;
  private String secretKey;
  private MessagePublisher messagePublisher;
  AmazonS3 s3Client;

  @Override
  public void initialize(TaskContext taskContext) {
    LOGGER.log(Level.INFO, "initializing task...");

    // retrieve a configuration property from the context
    bucketName = taskContext.get("bucket_name");
    accessKey = taskContext.get("bucket_accesskey");
    secretKey = taskContext.get("bucket_secretkey");

    // retrieve a service from the context
    messagePublisher = taskContext.getMessagePublisher();
    s3Client = new AmazonS3Client(new BasicAWSCredentials(accessKey, secretKey));
  }



  @Override
  public void run() {
    LOGGER.log(Level.INFO, "running task...");
    ListObjectsRequest listObjectsRequest = new ListObjectsRequest().withBucketName(bucketName);
    //org.apache.avro.tool.FromTextTool from = new FromTextTool();

    ObjectListing objectListing;

    do {
      objectListing = s3Client.listObjects(listObjectsRequest);
      for (S3ObjectSummary objectSummary : objectListing.getObjectSummaries()) {
        LOGGER.log(Level.INFO," - " + objectSummary.getKey() + "  " +
            "(size = " + objectSummary.getSize() +
            ")");
        S3Object s3object = s3Client.getObject(new GetObjectRequest(bucketName, objectSummary.getKey()));


        listObjectsRequest.setMarker(objectListing.getNextMarker());
        BufferedReader reader = new BufferedReader(new InputStreamReader(s3object.getObjectContent()));
        PrintStream output = null;
        try {
          output = new PrintStream("x.avro");
          List x = new ArrayList<String>();
          x.add("1");
          //from.run(s3object.getObjectContent(), output, output, x);
        } catch (Exception e) {

        }

        StringBuilder everything = new StringBuilder();
        String line;
        try {
          while ((line = reader.readLine()) != null) {
            everything.append(line + " ");
          }
          messagePublisher.publish(TOPIC_ALIAS,objectSummary.getKey() + " `~` " + everything);
        } catch (Exception e) {
          LOGGER.log(Level.SEVERE, "error reading file " + objectSummary.getKey());
        }
      }
    } while (objectListing.isTruncated());


  }

  @Override
  public void stop() {
    LOGGER.log(Level.INFO, "stopping task...");
    // no resources to clean up
  }
}
