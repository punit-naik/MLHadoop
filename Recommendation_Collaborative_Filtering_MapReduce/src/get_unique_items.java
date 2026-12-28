import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;

public class get_unique_items {

    public ArrayList<Integer> get(List<String> vals, int count) {
        TreeSet<Integer> items = new TreeSet<>();
        int limit = Math.min(count, vals.size());
        for (int i = 0; i < limit; i++) {
            String[] tokens = vals.get(i).trim().split(",");
            if (tokens.length >= 2) {
                items.add(Integer.parseInt(tokens[1].trim()));
            }
        }
        return new ArrayList<>(items);
    }

    public ArrayList<Integer> get(ArrayList<String> vals, int count) {
        return get((List<String>) vals, count);
    }
}
