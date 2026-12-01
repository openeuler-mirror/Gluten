-- q_array_sort.sql: array_sort expression e2e test
select array_sort(array(5, 3, 1, 4, 2)) as int_sorted,
       array_sort(array(2.5, cast(null as double), 1.5)) as double_sorted,
       array_sort(array('pear', 'apple', 'banana')) as str_sorted;

select c_customer_sk,
       array_sort(array(c_customer_sk % 10, c_customer_sk % 3, c_customer_sk % 7)) as sorted_remainders
from customer
where c_customer_sk is not null
limit 20;
