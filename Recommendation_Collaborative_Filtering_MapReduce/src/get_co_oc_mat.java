import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Computes the symmetric item-item co-occurrence matrix from {@code userId,itemId,rating} records,
 * regardless of input ordering.
 */
public class get_co_oc_mat {

    public HashMap<String, Integer> get(List<String> vals, int count) {
        int limit = Math.min(count, vals.size());
        Map<Integer, TreeSet<Integer>> itemsByUser = new HashMap<>();
        TreeSet<Integer> uniqueItems = new TreeSet<>();

        for (int i = 0; i < limit; i++) {
            String[] tokens = vals.get(i).trim().split(",");
            if (tokens.length < 2) {
                continue;
            }
            int user = Integer.parseInt(tokens[0].trim());
            int item = Integer.parseInt(tokens[1].trim());
            itemsByUser.computeIfAbsent(user, k -> new TreeSet<>()).add(item);
            uniqueItems.add(item);
        }

        HashMap<String, Integer> coOc = new HashMap<>();
        for (int itemA : uniqueItems) {
            for (int itemB : uniqueItems) {
                coOc.put(itemA + "," + itemB, 0);
            }
        }

        for (TreeSet<Integer> userItems : itemsByUser.values()) {
            List<Integer> list = new ArrayList<>(userItems);
            for (int i = 0; i < list.size(); i++) {
                int itemA = list.get(i);
                coOc.merge(itemA + "," + itemA, 1, Integer::sum);
                for (int j = i + 1; j < list.size(); j++) {
                    int itemB = list.get(j);
                    coOc.merge(itemA + "," + itemB, 1, Integer::sum);
                    coOc.merge(itemB + "," + itemA, 1, Integer::sum);
                }
            }
        }
        return coOc;
    }

    public HashMap<String, Integer> get(ArrayList<String> vals, int count) {
        return get((List<String>) vals, count);
    }

    /** Returns a numerically ordered co-occurrence matrix keyed by {@code itemA -> (itemB -> count)}. */
    public static TreeMap<Integer, TreeMap<Integer, Integer>> buildNested(List<String> vals) {
        Map<Integer, TreeSet<Integer>> itemsByUser = new HashMap<>();
        TreeSet<Integer> uniqueItems = new TreeSet<>();

        for (String line : vals) {
            String trimmed = line.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            String[] tokens = trimmed.split(",");
            if (tokens.length < 2) {
                continue;
            }
            int user = Integer.parseInt(tokens[0].trim());
            int item = Integer.parseInt(tokens[1].trim());
            itemsByUser.computeIfAbsent(user, k -> new TreeSet<>()).add(item);
            uniqueItems.add(item);
        }

        TreeMap<Integer, TreeMap<Integer, Integer>> matrix = new TreeMap<>();
        for (int itemA : uniqueItems) {
            TreeMap<Integer, Integer> row = new TreeMap<>();
            for (int itemB : uniqueItems) {
                row.put(itemB, 0);
            }
            matrix.put(itemA, row);
        }

        for (TreeSet<Integer> userItems : itemsByUser.values()) {
            List<Integer> list = new ArrayList<>(userItems);
            for (int i = 0; i < list.size(); i++) {
                int itemA = list.get(i);
                matrix.get(itemA).merge(itemA, 1, Integer::sum);
                for (int j = i + 1; j < list.size(); j++) {
                    int itemB = list.get(j);
                    matrix.get(itemA).merge(itemB, 1, Integer::sum);
                    matrix.get(itemB).merge(itemA, 1, Integer::sum);
                }
            }
        }
        return matrix;
    }
}
