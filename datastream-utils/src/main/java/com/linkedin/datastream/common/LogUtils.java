/**
 *  Copyright 2019 LinkedIn Corporation. All rights reserved.
 *  Licensed under the BSD 2-Clause License. See the LICENSE file in the project root for license information.
 *  See the NOTICE file in the project root for additional information regarding copyright ownership.
 */
package com.linkedin.datastream.common;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/**
 * Util class for logging-related methods
 */
public final class LogUtils {

  private LogUtils() {
  }

  private static final Logger LOG = LoggerFactory.getLogger(LogUtils.class.getName());
  private static final double BUFFER_1KB =  1024;

  private static void printNumberRange(StringBuilder stringBuilder, int start, int tail) {
    if (start == tail) {
      stringBuilder.append(start);
    } else {
      stringBuilder.append(start).append("-").append(tail);
    }
  }

  /**
   * Shortening the list of integers by merging consecutive numbers together. e.g.
   * [1, 2, 4, 5, 6] -> [1-2, 4-6]
   * @param list list of integers to generate logging String for
   * @return compacted String that merges consecutive numbers
   */
  public static String logNumberArrayInRange(List<Integer> list) {
    if (list == null || list.isEmpty()) {
      return "[]";
    }
    try {
      StringBuilder stringBuilder = new StringBuilder();
      stringBuilder.append("[");
      List<Integer> copiedList = new ArrayList<>(list);
      copiedList.sort(Integer::compareTo);
      int curStart = copiedList.get(0);
      int curTail = curStart;
      for (int i = 1; i < copiedList.size(); i++) {
        int num = copiedList.get(i);
        if (num <= curTail + 1) {
          curTail = num;
        } else {
          printNumberRange(stringBuilder, curStart, curTail);
          stringBuilder.append(", ");
          curStart = num;
          curTail = num;
        }
      }
      printNumberRange(stringBuilder, curStart, curTail);
      stringBuilder.append("]");
      return stringBuilder.toString();
    } catch (Exception e) {
      LOG.error("Failed to generate string for the int list in range", e);
      return list.toString();
    }
  }

  /**
   * Shortening the list of topic-partition mappings by merging partitions of the same topic together. e.g.
   * topic1-0, topic1-1, topic2-0 -> topic1:[0-1], topic2:[0]
   * @param partitions list of strings to generate logging string for
   * @return compacted String that merges partitions per topic
   */
  public static String logSummarizedTopicPartitionsMapping(List<String> partitions) {
    if (partitions == null || partitions.isEmpty()) {
      return "[]";
    }
    final Map<String, List<Integer>> topicPartitionsMap;
    try {
      topicPartitionsMap = partitions.stream()
          .map(TopicPartitionUtil::createTopicPartition)
          .collect(Collectors.groupingBy(TopicPartition::topic,
              Collectors.mapping(TopicPartition::partition, Collectors.toList())));
    } catch (NumberFormatException e) {
      LOG.error(e.getMessage());
      return String.join(",", partitions);
    }
    return topicPartitionsMap.keySet()
        .stream()
        .map(topicName -> new StringBuilder(topicName).append(":")
            .append(logNumberArrayInRange(topicPartitionsMap.get(topicName))))
        .collect(Collectors.joining(", "));
  }

  /**
   * prints one log line for each string smaller than a given size limit, splitting longer messages into multiple part
   * @param log logger to use for logging
   * @param message string to be logged
   * @param contextPrefix string that provides context for what is being logged, which will be added right before the
   *                      actual message being logged (e.g. contextPrefix="Live task: ", Log line="Live task: message")
   * @param sizeLimit size limit of each log line
   */
  public static void logStringsUnderSizeLimit(Logger log, String message, String contextPrefix, double sizeLimit) {
    if (sizeLimit <= BUFFER_1KB) {
      throw new IllegalArgumentException("Log size limit cannot be set to less than or equal to 1KB");
    } else if (!isLessThanSizeLimit(contextPrefix, BUFFER_1KB)) {
      throw new IllegalArgumentException("Context prefix cannot be longer than 1KB in size");
    } else {
      int bufferAdjustedSizeLimit = (int) (sizeLimit - BUFFER_1KB);
      logStringsUnderSizeLimit(log, message, contextPrefix, 1, bufferAdjustedSizeLimit);
    }
  }

  /**
   * helper function to print and keep log lines under a certain size limit
   * @param log logger to use for logging
   * @param message string to be logged
   * @param contextPrefix string that provides context for what is being logged
   * @param part printed in the log message to keep track of how many parts a larger message has been split into
   * @param adjustedSizeLimit buffer adjusted size limit to account for extra bytes in the log line (e.g. timestamp, avro wrapping)
   */
  private static void logStringsUnderSizeLimit(Logger log, String message, String contextPrefix, int part,
      int adjustedSizeLimit) {
    if (isLessThanSizeLimit(message, adjustedSizeLimit)) {
      if (part == 1) {
        log.info("{}={}", contextPrefix,  message);
      } else {
        log.info("{} (part {})={}", contextPrefix, part,  message);
      }
      return;
    }
    List<String> parts = splitUnderByteLimit(message, adjustedSizeLimit);
    for (int i = 0; i < parts.size(); i++) {
      log.info("{} (part {})={}", contextPrefix, part + i, parts.get(i));
    }
  }

  /**
   * Splits a string into parts whose UTF-8 encoding is at most maxBytes each. Splits only fall on code point
   * boundaries, so multi-byte characters and surrogate pairs are never cut in half.
   * @param message string to split
   * @param maxBytes maximum size in UTF-8 bytes of each part; must be at least 4, the size of the largest code point
   * @return the parts, in order; joining them gives back the message
   */
  static List<String> splitUnderByteLimit(String message, int maxBytes) {
    if (maxBytes < 4) {
      throw new IllegalArgumentException("maxBytes must be at least 4");
    }
    List<String> parts = new ArrayList<>();
    int start = 0;
    int partBytes = 0;
    int i = 0;
    while (i < message.length()) {
      int codePoint = message.codePointAt(i);
      int codePointBytes = utf8Length(codePoint);
      if (partBytes + codePointBytes > maxBytes) {
        parts.add(message.substring(start, i));
        start = i;
        partBytes = 0;
      }
      partBytes += codePointBytes;
      i += Character.charCount(codePoint);
    }
    if (start < message.length()) {
      parts.add(message.substring(start));
    }
    return parts;
  }

  private static int utf8Length(int codePoint) {
    if (codePoint < 0x80) {
      return 1;
    } else if (codePoint < 0x800) {
      return 2;
    } else if (codePoint < 0x10000) {
      // Unpaired surrogates are encoded as '?' (1 byte) by String.getBytes, so 3 is an upper bound here
      return 3;
    }
    return 4;
  }

  /**
   * helper function to check if string size is less than size limit
   * @param message string to check size of
   * @return true if message is less than size limit
   */
  private static boolean isLessThanSizeLimit(String message, double sizeLimit) {
    double sizeInMB = getStringSizeInBytes(message);
    return sizeInMB < sizeLimit;
  }

  /**
   * helper function to get the size of a string (default charset UTF) in bytes
   * @param message string to measure
   * @return size of message in bytes
   */
  private static double getStringSizeInBytes(String message) {
    if (Objects.nonNull(message) && !message.isEmpty()) {
      return (message.getBytes(StandardCharsets.UTF_8).length);
    }
    return 0;
  }
}
