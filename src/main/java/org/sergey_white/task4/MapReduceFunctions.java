package org.sergey_white.task4;

import java.util.ArrayList;
import java.util.List;

public class MapReduceFunctions {
    public static List<Entry> map(String fileName, String content) {
        List<Entry> result = new ArrayList<>();
        String[] words = content.trim().split("\\s+");
        for (String word : words) {
            if (!word.isEmpty()) {
                result.add(new Entry(word, "1"));
            }
        }
        return result;
    }

    public static String reduce(String key, List<String> values) {
        return String.valueOf(values.size());
    }
}