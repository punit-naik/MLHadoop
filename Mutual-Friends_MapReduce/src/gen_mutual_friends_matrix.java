import java.util.ArrayList;
import java.util.Collections;
import java.util.Map.Entry;
import java.util.TreeMap;

/**
 * Computes pairwise mutual friends in-memory without mutating input friend lists.
 */
public class gen_mutual_friends_matrix {

    public TreeMap<String, ArrayList<String>> generate(TreeMap<String, ArrayList<String>> friendsMap) {
        TreeMap<String, ArrayList<String>> result = new TreeMap<>();
        for (Entry<String, ArrayList<String>> s1 : friendsMap.entrySet()) {
            for (Entry<String, ArrayList<String>> s2 : friendsMap.entrySet()) {
                if (s1.getKey().equals(s2.getKey())) {
                    continue;
                }
                if (compareIds(s2.getKey(), s1.getKey()) > 0) {
                    ArrayList<String> mutual = new ArrayList<>(s1.getValue());
                    mutual.retainAll(s2.getValue());
                    Collections.sort(mutual);
                    result.put(s1.getKey() + "," + s2.getKey(), mutual);
                }
            }
        }
        return result;
    }

    static int compareIds(String a, String b) {
        try {
            return Long.compare(Long.parseLong(a), Long.parseLong(b));
        } catch (NumberFormatException e) {
            return a.compareTo(b);
        }
    }
}
